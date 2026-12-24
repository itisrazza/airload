mod bundle;
mod identity;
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
    /// Public cert.der of the trusted peer (defaults to this identity)
    #[arg(long, global = true)]
    peer: Option<PathBuf>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Create or show this machine's public certificate path
    Init,
    /// Accept one deployment at a time until interrupted
    Serve {
        #[arg(long, default_value = "127.0.0.1:4587")]
        bind: SocketAddr,
    },
    /// Upload an executable or directory and stream its output
    Run {
        path: PathBuf,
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

async fn deploy(conn: &Connection, tx: &mut SendStream, rx: &mut RecvStream) -> Result<()> {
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
    let root = bundle::receive(rx, &req.manifest).await?;
    ensure!(rx.read_u8().await? == 1, "missing launch confirmation");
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

async fn session(conn: Connection) -> Result<()> {
    let (mut tx, mut rx) = timeout(Duration::from_secs(10), conn.accept_bi()).await??;
    ensure!(rx.read_u8().await? == 1, "invalid hello");
    frame(
        &mut tx,
        READY,
        format!("{}/{}", std::env::consts::OS, std::env::consts::ARCH).as_bytes(),
    )
    .await?;
    let result = deploy(&conn, &mut tx, &mut rx).await;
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

async fn serve(ep: quinn::Endpoint) -> Result<i32> {
    eprintln!("Airload listening on {}", ep.local_addr()?);
    let interrupt = shutdown();
    tokio::pin!(interrupt);
    let mut sessions = tokio::task::JoinSet::new();
    let slot = std::sync::Arc::new(tokio::sync::Semaphore::new(1));
    loop {
        tokio::select! {
            _=&mut interrupt=>break,
            Some(result)=sessions.join_next()=>{result?;},
            incoming=ep.accept()=>{
                let incoming=incoming.context("receiver closed")?;
                if sessions.len()>=16 {incoming.refuse();continue}
                let slot=slot.clone();
                sessions.spawn(async move {
                    let conn=match incoming.await{
                        Ok(conn)=>conn,
                        Err(e)=>{eprintln!("Handshake failed: {e}");return}
                    };
                    let Ok(_permit)=slot.try_acquire() else {conn.close(1u8.into(),b"busy");return};
                    eprintln!("Authenticated {}",conn.remote_address());
                    if let Err(e)=session(conn).await {eprintln!("Session ended: {e:#}");}
                });
            }
        }
    }
    ep.close(0u8.into(), b"stopping");
    while let Some(result) = sessions.join_next().await {
        result?;
    }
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

async fn execute() -> Result<i32> {
    let cli = Cli::parse();
    let dir = cli
        .identity
        .or_else(|| std::env::home_dir().map(|p| p.join(".airload")))
        .context("specify --identity")?;
    identity::init(&dir)?;
    let peer = cli.peer.as_deref();
    match cli.command {
        Command::Init => {
            println!("{}", dir.join("cert.der").display());
            Ok(0)
        }
        Command::Serve { bind } => serve(identity::endpoint(&dir, peer, bind, true)?).await,
        Command::Run {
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
            let ep = identity::endpoint(&dir, peer, bind.parse()?, false)?;
            let conn = identity::connect(&ep, device).await?;
            let result = tokio::select! {
                r=client(conn.clone(),path,manifest,args,tunnels)=>r,
                _=shutdown()=>Ok(130),
            };
            conn.close(0u8.into(), b"done");
            ep.wait_idle().await;
            result
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let code = execute().await?;
    std::process::exit(code)
}
