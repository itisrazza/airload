mod bundle;
#[cfg(all(target_os = "linux", feature = "gui"))]
mod gamepad;
#[cfg(feature = "gui")]
mod gui;
mod identity;
mod monitor;
mod pairing;
mod process;
mod tunnel;

use anyhow::{Context, Result, bail, ensure};
use clap::{Parser, Subcommand};
use process::Event;
use quinn::{Connection, RecvStream, SendStream};
use serde::{Deserialize, Serialize};
use std::{net::SocketAddr, path::PathBuf, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    sync::{mpsc, oneshot},
    time::timeout,
};

#[derive(Parser)]
#[command(version, about = "Send and run native builds on a trusted device")]
struct Cli {
    /// Private identity directory (defaults to ~/.airload)
    #[arg(long, global = true)]
    identity: Option<PathBuf>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Create or show this machine's public certificate path
    Init,
    /// Pair with a receiver without sending a build
    Pair {
        #[arg(long, default_value = "127.0.0.1:4587")]
        device: SocketAddr,
    },
    /// Remove a saved receiver or revoke the trusted client while stopped
    Forget {
        #[arg(long, conflicts_with = "client", required_unless_present = "client")]
        device: Option<SocketAddr>,
        #[arg(long)]
        client: bool,
    },
    /// Launch the graphical receiver
    #[cfg(feature = "gui")]
    Gui {
        #[arg(long, default_value = "127.0.0.1:4587")]
        bind: SocketAddr,
    },
    /// Accept one deployment at a time until interrupted
    Serve {
        #[arg(long, default_value = "127.0.0.1:4587")]
        bind: SocketAddr,
    },
    /// Upload an executable or directory and stream its output
    Run {
        path: PathBuf,
        /// Require prior pairing and stop on a byte or EOF from the parent on stdin
        #[arg(long, alias = "editor")]
        non_interactive: bool,
        #[arg(long)]
        exec: Option<String>,
        #[arg(long, default_value = "127.0.0.1:4587")]
        device: SocketAddr,
        /// Forward local TCP to device (tcp:PORT:127.0.0.1:PORT)
        #[arg(short = 'L')]
        forward: Vec<String>,
        /// Forward device TCP to workstation (tcp:PORT:127.0.0.1:PORT)
        #[arg(short = 'R')]
        reverse: Vec<String>,
        #[arg(last = true)]
        args: Vec<String>,
    },
}

#[derive(Serialize, Deserialize)]
struct Request {
    manifest: bundle::Manifest,
    args: Vec<String>,
    tunnels: Vec<tunnel::Tunnel>,
    os: String,
    arch: String,
}

const MAX_HEADER: usize = 8 * 1024 * 1024;
const READY: u8 = 1;
const OUT: u8 = 2;
const ERR: u8 = 3;
const EXIT: u8 = 4;
const ERROR: u8 = 5;

async fn frame(tx: &mut SendStream, tag: u8, data: &[u8]) -> Result<()> {
    tx.write_u8(tag).await?;
    tx.write_u32(data.len().try_into()?).await?;
    tx.write_all(data).await?;
    Ok(())
}

async fn deploy(
    conn: &Connection,
    tx: &mut SendStream,
    rx: &mut RecvStream,
    monitor: &monitor::Monitor,
) -> Result<()> {
    let n = rx.read_u32().await? as usize;
    ensure!(n <= MAX_HEADER, "request too large");
    let mut bytes = vec![0; n];
    rx.read_exact(&mut bytes).await?;
    let req: Request = serde_json::from_slice(&bytes)?;
    ensure!(
        req.os == std::env::consts::OS && req.arch == std::env::consts::ARCH,
        "target platform changed"
    );
    let _listeners = tunnel::start(conn.clone(), &req.tunnels, true).await?;
    frame(tx, READY, &[]).await?;
    let total = req
        .manifest
        .files
        .iter()
        .try_fold(0u64, |n, f| n.checked_add(f.size))
        .context("invalid upload size")?;
    monitor.receiving(&req.manifest.entry, total);
    let root = bundle::receive_with_progress(rx, &req.manifest, |n| monitor.progress(n)).await?;
    ensure!(rx.read_u8().await? == 1, "missing launch confirmation");
    monitor.running();
    eprintln!("Launching {:?}", req.manifest.entry);
    let (events, mut output) = mpsc::channel(16);
    let (stop, cancel) = oneshot::channel();
    let child = process::run(root.path(), &req.manifest.entry, &req.args, events, cancel);
    tokio::pin!(child);
    let mut done = false;
    let relay = async {
        loop {
            let event = tokio::select! {
                result=&mut child,if !done=>{done=true; result?;continue;}
                event=output.recv()=>event.context("child closed output without status")?,
            };
            match event {
                Event::Out(data) => frame(tx, OUT, &data).await?,
                Event::Err(data) => frame(tx, ERR, &data).await?,
                Event::Exit(code) => break Ok::<_, anyhow::Error>(code),
            }
        }
    };
    let status = tokio::select! {
        result=relay=>result,
        _=rx.read_u8()=>Err(anyhow::anyhow!("client disconnected or cancelled")),
    };
    drop(output);
    let _ = stop.send(());
    if !done {
        child.await?;
    }
    let code = status?;
    monitor.exit_code(code);
    frame(tx, EXIT, &code.to_be_bytes()).await?;
    Ok(())
}

async fn shutdown() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut term = signal(SignalKind::terminate()).expect("SIGTERM handler");
        tokio::select! {_=term.recv()=>{},_=tokio::signal::ctrl_c()=>{}}
    }
    #[cfg(not(unix))]
    let _ = tokio::signal::ctrl_c().await;
}

async fn session(conn: Connection, monitor: &monitor::Monitor) -> Result<()> {
    let (mut tx, mut rx) = timeout(Duration::from_secs(10), conn.accept_bi()).await??;
    ensure!(rx.read_u8().await? == 1, "invalid hello");
    frame(
        &mut tx,
        READY,
        format!("{}/{}", std::env::consts::OS, std::env::consts::ARCH).as_bytes(),
    )
    .await?;
    let result = deploy(&conn, &mut tx, &mut rx, monitor).await;
    if let Err(e) = &result {
        let _ = frame(&mut tx, ERROR, format!("{e:#}").as_bytes()).await;
    }
    let _ = tx.finish();
    let _ = timeout(Duration::from_secs(2), tx.stopped()).await;
    result
}

async fn read_frame(rx: &mut RecvStream) -> Result<(u8, Vec<u8>)> {
    let tag = rx.read_u8().await?;
    let n = rx.read_u32().await? as usize;
    ensure!(n <= MAX_HEADER, "oversize reply");
    let mut data = vec![0; n];
    rx.read_exact(&mut data).await?;
    if tag == ERROR {
        bail!("receiver: {}", String::from_utf8_lossy(&data));
    }
    Ok((tag, data))
}

pub(crate) async fn serve(receiver: pairing::Receiver, monitor: monitor::Monitor) -> Result<i32> {
    eprintln!("Airload listening on {}", receiver.local_addr()?);
    let interrupt = shutdown();
    tokio::pin!(interrupt);
    let (ep, trusted) = tokio::select! {
        _=&mut interrupt=>return Ok(0),
        _=monitor.wait_shutdown()=>return Ok(0),
        result=receiver.authorize(&monitor)=>result?,
    };
    let trusted = std::sync::Arc::new(trusted);
    let mut sessions = tokio::task::JoinSet::new();
    let slot = std::sync::Arc::new(tokio::sync::Semaphore::new(1));
    loop {
        tokio::select! {
            _=&mut interrupt=>{monitor.stop();break},
            _=monitor.wait_shutdown()=>{monitor.stop();break},
            Some(result)=sessions.join_next()=>{result?;},
            incoming=ep.accept()=>{
                let incoming=incoming.context("receiver closed")?;
                if sessions.len()>=16 {incoming.refuse();continue}
                let slot=slot.clone();
                let trusted=trusted.clone();
                let monitor=monitor.clone();
                sessions.spawn(async move {
                    let conn=match incoming.await{
                        Ok(conn)=>conn,
                        Err(e)=>{eprintln!("Handshake failed: {e}");return}
                    };
                    if identity::check_pin(&conn,&trusted).is_err() {
                        conn.close(1u8.into(),b"untrusted client");
                        return;
                    }
                    let Ok(_permit)=slot.try_acquire() else {conn.close(1u8.into(),b"busy");return};
                    eprintln!("Authenticated {}",conn.remote_address());
                    monitor.connected(conn.clone());
                    let result = session(conn, &monitor).await;
                    if let Err(e)=&result {eprintln!("Session ended: {e:#}");}
                    monitor.ended(&result);
                });
            }
        }
    }
    ep.close(0u8.into(), b"stopping");
    while let Some(result) = sessions.join_next().await {
        result?;
    }
    monitor.offline();
    Ok(0)
}

async fn client(
    conn: Connection,
    path: PathBuf,
    manifest: bundle::Manifest,
    args: Vec<String>,
    tunnels: Vec<tunnel::Tunnel>,
) -> Result<i32> {
    let (mut tx, mut rx) = conn.open_bi().await?;
    tx.write_u8(1).await?;
    let (tag, hello) = read_frame(&mut rx).await?;
    ensure!(tag == READY, "bad handshake");
    let platform = std::str::from_utf8(&hello)?;
    let (os, arch) = platform.split_once('/').context("invalid platform")?;
    eprintln!("Sending {} file(s) to {platform}", manifest.files.len());
    let req = Request {
        manifest,
        args,
        tunnels,
        os: os.into(),
        arch: arch.into(),
    };
    let bytes = serde_json::to_vec(&req)?;
    ensure!(bytes.len() <= MAX_HEADER, "request too large");
    let _listeners = tunnel::start(conn.clone(), &req.tunnels, false).await?;
    tx.write_u32(bytes.len() as u32).await?;
    tx.write_all(&bytes).await?;
    ensure!(read_frame(&mut rx).await?.0 == READY, "upload rejected");
    bundle::send(&mut tx, &path, &req.manifest).await?;
    tx.write_u8(1).await?;
    let mut stdout = tokio::io::stdout();
    let mut stderr = tokio::io::stderr();
    loop {
        let (tag, data) = read_frame(&mut rx).await?;
        match tag {
            OUT => {
                stdout.write_all(&data).await?;
                stdout.flush().await?;
            }
            ERR => {
                stderr.write_all(&data).await?;
                stderr.flush().await?;
            }
            EXIT if data.len() == 4 => return Ok(i32::from_be_bytes(data.try_into().unwrap())),
            _ => bail!("unexpected receiver response"),
        }
    }
}

// A blocking Tokio stdin read would delay runtime shutdown on normal game exit.
async fn parent_stop() {
    let (stop, stopped) = oneshot::channel();
    std::thread::spawn(move || {
        use std::io::Read;
        let _ = std::io::stdin().read_exact(&mut [0]);
        let _ = stop.send(());
    });
    let _ = stopped.await;
}

async fn execute(cli: Cli) -> Result<i32> {
    let dir = cli
        .identity
        .or_else(|| std::env::home_dir().map(|p| p.join(".airload")))
        .context("specify --identity")?;
    identity::init(&dir)?;

    match cli.command {
        #[cfg(feature = "gui")]
        Command::Gui { .. } => unreachable!(),
        Command::Init => {
            println!("{}", dir.join("cert.der").display());
            Ok(0)
        }
        Command::Pair { device } => {
            pairing::pair_new(&dir, device).await?;
            eprintln!("Paired with {device}");
            Ok(0)
        }
        Command::Forget { device, .. } => {
            if let Some(addr) = device {
                pairing::forget_receiver(&dir, addr)?;
            } else {
                pairing::forget_client(&dir)?;
            }
            Ok(0)
        }
        Command::Serve { bind } => {
            serve(
                pairing::receiver(&dir, bind)?.terminal(),
                monitor::Monitor::default(),
            )
            .await
        }
        Command::Run {
            non_interactive,
            path,
            exec,
            device,
            forward,
            reverse,
            args,
        } => {
            ensure!(
                !path.is_dir() || exec.is_some(),
                "directories require --exec <relative-path>"
            );
            let manifest = bundle::pack(&path, exec.as_deref())?;
            let tunnels = forward
                .iter()
                .map(|s| tunnel::parse(s, false))
                .chain(reverse.iter().map(|s| tunnel::parse(s, true)))
                .collect::<Result<Vec<_>>>()?;
            let bind = if device.is_ipv4() {
                "0.0.0.0:0"
            } else {
                "[::]:0"
            };
            let trusted = pairing::trusted_receiver(&dir, device, !non_interactive).await?;
            let mut ep = quinn::Endpoint::client(bind.parse()?)?;
            identity::configure(&mut ep, &dir, &trusted, false)?;
            let conn = identity::connect(&ep, device)
                .await
                .context("cannot authenticate paired receiver; check its address and identity")?;
            identity::check_pin(&conn, &trusted)?;
            let result = tokio::select! {
                r=client(conn.clone(),path,manifest,args,tunnels)=>r,
                _=shutdown()=>Ok(130),
                _=parent_stop(), if non_interactive=>Ok(130),
            };
            conn.close(0u8.into(), b"done");
            ep.wait_idle().await;
            result
        }
    }
}

fn main() -> Result<()> {
    #[cfg(all(target_os = "macos", feature = "gui"))]
    if std::env::args_os().len() == 1
        && std::env::current_exe()?.ends_with("Airload.app/Contents/MacOS/Airload")
    {
        return gui::run(
            std::env::home_dir()
                .context("missing home directory")?
                .join(".airload"),
            "127.0.0.1:4587".parse()?,
        );
    }
    let cli = Cli::parse();
    #[cfg(feature = "gui")]
    if let Command::Gui { bind } = cli.command {
        let dir = cli
            .identity
            .or_else(|| std::env::home_dir().map(|p| p.join(".airload")))
            .context("specify --identity")?;
        return gui::run(dir, bind);
    }
    let code = tokio::runtime::Runtime::new()?.block_on(execute(cli))?;
    std::process::exit(code)
}
