//! First-use enrollment only. No deployment messages are accepted over TCP.
//! Peers swap public certificates, then either the PIN or the receiver's Trust
//! button completes pairing. SPAKE2 authenticates the PIN and binds both
//! certificates with role-specific confirmation tags. Trust skips that proof, so
//! it relies on the network and the displayed sender IP.
use crate::{identity, monitor::Monitor};
use anyhow::{Context, Result, ensure};
use ring::{
    hmac,
    rand::{SecureRandom, SystemRandom},
};
use spake2::{Ed25519Group, Identity, Password, Spake2};
use std::{
    fs,
    io::{self, Write},
    net::{IpAddr, SocketAddr},
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::timeout,
};

const WINDOW: Duration = Duration::from_secs(120);
const EXCHANGE: Duration = Duration::from_secs(120);
const CLIENT_FILE: &str = "trusted-client.der";
const MAGIC: &[u8] = b"Airload/pair/2";
const MAX_CERT: usize = 4096;
/// Slows PIN guessing now that a correct PIN needs no local approval.
const RETRY_DELAY: Duration = Duration::from_secs(1);
const BY_PIN: u8 = 1;
const BY_TRUST: u8 = 2;
const PORT_ATTEMPTS: usize = 16;

fn device_path(dir: &Path, addr: SocketAddr) -> PathBuf {
    dir.join(format!(
        "receiver-{}.der",
        addr.to_string().replace(':', "_")
    ))
}
pub fn forget_client(dir: &Path) -> Result<()> {
    fs::remove_file(dir.join(CLIENT_FILE)).context("no removable paired client")
}
pub fn forget_receiver(dir: &Path, addr: SocketAddr) -> Result<()> {
    fs::remove_file(device_path(dir, addr)).context("no removable receiver at this address")
}
fn save(path: &Path, cert: &[u8]) -> Result<()> {
    let mut file =
        tempfile::NamedTempFile::new_in(path.parent().context("missing identity directory")?)?;
    file.write_all(cert)?;
    file.as_file().sync_all()?;
    file.persist_noclobber(path)
        .context("cannot save pairing; existing trust is never replaced")?;
    Ok(())
}

fn new_pin() -> Result<String> {
    let mut digits = String::new();
    let rng = SystemRandom::new();
    while digits.len() < 8 {
        let mut b = [0u8; 1];
        rng.fill(&mut b)
            .map_err(|_| anyhow::anyhow!("random PIN generation failed"))?;
        if b[0] < 250 {
            digits.push(char::from(b'0' + b[0] % 10));
        }
    }
    Ok(digits)
}

struct Proof {
    key: hmac::Key,
    client: Vec<u8>,
    receiver: Vec<u8>,
}

impl Proof {
    fn message(&self, role: &[u8]) -> Vec<u8> {
        let mut transcript = MAGIC.to_vec();
        for field in [role, &self.client, &self.receiver] {
            transcript.extend_from_slice(&(field.len() as u32).to_be_bytes());
            transcript.extend_from_slice(field);
        }
        transcript
    }
    async fn send(&self, s: &mut TcpStream, role: &[u8]) -> Result<()> {
        let tag = hmac::sign(&self.key, &self.message(role));
        s.write_all(tag.as_ref()).await?;
        Ok(())
    }
    async fn verify(&self, s: &mut TcpStream, role: &[u8]) -> Result<()> {
        let mut tag = [0u8; 32];
        s.read_exact(&mut tag).await?;
        hmac::verify(&self.key, &self.message(role), &tag)
            .map_err(|_| anyhow::anyhow!("incorrect PIN or pairing transcript changed"))
    }
}

struct Certificates {
    client: Vec<u8>,
    receiver: Vec<u8>,
}

async fn swap_certificates(s: &mut TcpStream, dir: &Path, receiver: bool) -> Result<Certificates> {
    let local = fs::read(dir.join("cert.der"))?;
    ensure!(
        (1..=MAX_CERT).contains(&local.len()),
        "invalid local certificate size"
    );
    s.write_all(MAGIC).await?;
    s.write_u16(local.len() as u16).await?;
    s.write_all(&local).await?;
    let mut magic = [0; MAGIC.len()];
    s.read_exact(&mut magic).await?;
    ensure!(
        magic == MAGIC,
        "incompatible pairing protocol; update Airload on both machines"
    );
    let len = s.read_u16().await? as usize;
    ensure!(
        (1..=MAX_CERT).contains(&len),
        "invalid peer certificate size"
    );
    let mut remote = vec![0; len];
    s.read_exact(&mut remote).await?;
    let (client, receiver) = if receiver {
        (remote, local)
    } else {
        (local, remote)
    };
    Ok(Certificates { client, receiver })
}

/// Send this side's SPAKE2 message and derive the key from the peer's.
///
/// The client sends `BY_PIN` first, and the receiver repeats it in reply. The
/// receiver answers `BY_TRUST` instead if Trust was chosen in the meantime.
async fn exchange(
    s: &mut TcpStream,
    certs: Certificates,
    pin: &str,
    receiver: bool,
) -> Result<Option<Proof>> {
    let password = Password::new(pin.as_bytes());
    let a = Identity::new(b"Airload/pair/2/client");
    let b = Identity::new(b"Airload/pair/2/receiver");
    let (state, outgoing) = if receiver {
        Spake2::<Ed25519Group>::start_b(&password, &a, &b)
    } else {
        Spake2::<Ed25519Group>::start_a(&password, &a, &b)
    };
    s.write_u8(BY_PIN).await?;
    s.write_all(&outgoing).await?;
    if !receiver && read_choice(s).await? == BY_TRUST {
        return Ok(None);
    }
    let mut incoming = vec![0; outgoing.len()];
    s.read_exact(&mut incoming).await?;
    let secret = state
        .finish(&incoming)
        .map_err(|_| anyhow::anyhow!("invalid pairing exchange"))?;
    Ok(Some(Proof {
        key: hmac::Key::new(hmac::HMAC_SHA256, &secret),
        client: certs.client,
        receiver: certs.receiver,
    }))
}

async fn read_choice(s: &mut TcpStream) -> Result<u8> {
    let choice = s.read_u8().await.context("the other side ended pairing")?;
    ensure!(
        matches!(choice, BY_PIN | BY_TRUST),
        "unexpected pairing message"
    );
    Ok(choice)
}

pub struct Receiver {
    dir: PathBuf,
    ep: quinn::Endpoint,
    trust: Option<Trust>,
    terminal: bool,
}

enum Trust {
    Known(Vec<u8>),
    Pairing(std::net::TcpListener),
}

/// Bind UDP and TCP to the same port, trying others only if the OS chose it.
///
/// A port free for UDP can be taken for TCP, or reserved by Windows, which
/// reports `PermissionDenied`.
fn bind_pairing(
    bind: SocketAddr,
    mut bind_tcp: impl FnMut(SocketAddr) -> io::Result<std::net::TcpListener>,
) -> Result<(quinn::Endpoint, std::net::TcpListener)> {
    let mut attempts = 1;
    loop {
        let ep = quinn::Endpoint::client(bind)?;
        let addr = ep.local_addr()?;
        match bind_tcp(addr) {
            Ok(listener) => return Ok((ep, listener)),
            Err(e)
                if bind.port() == 0
                    && attempts < PORT_ATTEMPTS
                    && matches!(
                        e.kind(),
                        io::ErrorKind::AddrInUse | io::ErrorKind::PermissionDenied
                    ) =>
            {
                attempts += 1
            }
            Err(e) => {
                return Err(e).with_context(|| format!("cannot bind pairing TCP port at {addr}"));
            }
        }
    }
}

pub fn receiver(dir: &Path, bind: SocketAddr) -> Result<Receiver> {
    identity::init(dir)?;
    let path = dir.join(CLIENT_FILE);
    let (ep, trust) = if path.try_exists()? {
        let peer = fs::read(path)?;
        let mut ep = quinn::Endpoint::client(bind)?;
        identity::configure(&mut ep, dir, &peer, true)?;
        (ep, Trust::Known(peer))
    } else {
        let (ep, listener) = bind_pairing(bind, std::net::TcpListener::bind)?;
        listener.set_nonblocking(true)?;
        (ep, Trust::Pairing(listener))
    };
    Ok(Receiver {
        dir: dir.to_owned(),
        ep,
        trust: Some(trust),
        terminal: false,
    })
}

impl Receiver {
    pub fn terminal(mut self) -> Self {
        self.terminal = true;
        self
    }
    pub fn local_addr(&self) -> std::io::Result<SocketAddr> {
        self.ep.local_addr()
    }

    async fn enroll(
        &mut self,
        listener: std::net::TcpListener,
        monitor: &Monitor,
    ) -> Result<Vec<u8>> {
        let listener = TcpListener::from_std(listener)?;
        let terminal_pin = if self.terminal {
            let pin = new_pin()?;
            eprintln!("Pairing PIN: {pin}");
            Some(pin)
        } else {
            None
        };
        loop {
            let (mut stream, addr) = listener.accept().await?;
            let ip = addr.ip().to_canonical();
            if banned(&self.dir)?.contains(&ip) {
                continue;
            }
            let pin = match &terminal_pin {
                Some(pin) => pin.clone(),
                None => new_pin()?,
            };
            let mut decision = monitor.request(ip, pin.clone());
            let mut veto = decision.clone();
            // A ban can interrupt the exchange at any point.
            // Use a dedicated decision channel so GUI notifications cannot steal it.
            let handshake = async {
                let certs = swap_certificates(&mut stream, &self.dir, true).await?;
                let client = certs.client.clone();
                let choice = tokio::select! {
                    biased;
                    trusted=async{decision.wait_for(|v| *v==Some(true)).await.is_ok()}=>{
                        ensure!(trusted, "request cancelled");
                        BY_TRUST
                    }
                    choice=read_choice(&mut stream)=>choice?,
                };
                // Only the local decision above may grant trust.
                if choice == BY_TRUST {
                    ensure!(
                        *decision.borrow() == Some(true),
                        "sender cannot trust itself"
                    );
                    return Ok((client, None));
                }
                let proof = exchange(&mut stream, certs, &pin, true)
                    .await?
                    .context("PIN exchange ended early")?;
                proof.send(&mut stream, b"receiver").await?;
                proof.verify(&mut stream, b"client").await?;
                Ok::<_, anyhow::Error>((client, Some(proof)))
            };
            let result = tokio::select! {
                biased;
                _=veto.wait_for(|v| *v==Some(false))=>{
                    monitor.clear_request();
                    let mut file=fs::OpenOptions::new().create(true).append(true).open(self.dir.join("banned-ips"))?;
                    writeln!(file,"{ip}")?;
                    file.sync_all()?;
                    monitor.record(format!("Banned sender {ip}"));
                    continue
                }
                result=timeout(WINDOW,handshake)=>result.context("pairing PIN expired").and_then(|r|r),
            };
            monitor.clear_request();
            let (client, proof) = match result {
                Ok(paired) => paired,
                Err(e) if self.terminal => return Err(e),
                Err(_) => {
                    monitor.record(format!("Pairing ended for {ip}"));
                    tokio::time::sleep(RETRY_DELAY).await;
                    continue;
                }
            };
            identity::configure(&mut self.ep, &self.dir, &client, true)?;
            save(&self.dir.join(CLIENT_FILE), &client)?;
            match proof {
                Some(proof) => proof.send(&mut stream, b"saved").await?,
                None => {
                    stream.write_u8(BY_TRUST).await?;
                    stream.shutdown().await?;
                    // Closing with an unread PIN message would reset the connection
                    // and could discard the reply.
                    let _ = timeout(
                        Duration::from_secs(2),
                        tokio::io::copy(&mut stream, &mut tokio::io::sink()),
                    )
                    .await;
                }
            }
            monitor.record(format!("Paired with {ip}"));
            return Ok(client);
        }
    }

    pub async fn authorize(mut self, monitor: &Monitor) -> Result<(quinn::Endpoint, Vec<u8>)> {
        let peer = match self.trust.take().context("receiver already authorized")? {
            Trust::Known(peer) => peer,
            Trust::Pairing(listener) if self.terminal => {
                timeout(WINDOW, self.enroll(listener, monitor))
                    .await
                    .context("pairing PIN expired")??
            }
            Trust::Pairing(listener) => self.enroll(listener, monitor).await?,
        };
        monitor.pairing(None, "Paired");
        if self.terminal {
            eprintln!("Paired");
        }
        Ok((self.ep, peer))
    }
}

pub fn banned(dir: &Path) -> Result<Vec<IpAddr>> {
    let path = dir.join("banned-ips");
    if !path.try_exists()? {
        return Ok(Vec::new());
    }
    fs::read_to_string(path)?
        .lines()
        .filter(|s| !s.trim().is_empty())
        .map(|s| {
            s.trim()
                .parse::<IpAddr>()
                .context("invalid banned IP entry")
        })
        .collect()
}
#[cfg(feature = "gui")]
pub fn unban(dir: &Path, ip: IpAddr) -> Result<()> {
    let mut entries = banned(dir)?;
    entries.retain(|entry| *entry != ip);
    let path = dir.join("banned-ips");
    let mut file = tempfile::NamedTempFile::new_in(dir)?;
    for entry in entries {
        writeln!(file, "{entry}")?;
    }
    file.as_file().sync_all()?;

    file.persist(&path)?;
    Ok(())
}

pub async fn trusted_receiver(
    dir: &Path,
    addr: SocketAddr,
    allow_pairing: bool,
) -> Result<Vec<u8>> {
    let path = device_path(dir, addr);
    if path.try_exists()? {
        return Ok(fs::read(path)?);
    }
    ensure!(
        allow_pairing,
        "unpaired receiver. Run airload pair --device {addr} in a terminal first"
    );
    pair_new(dir, addr).await
}

pub async fn pair_new(dir: &Path, addr: SocketAddr) -> Result<Vec<u8>> {
    pair_with(dir, addr, read_pin(addr)).await
}

/// Read the PIN on its own thread so that Trust on the receiver can end the wait.
/// The PIN is echoed, as it works once and is already on the receiver's screen.
async fn read_pin(addr: SocketAddr) -> Result<String> {
    eprint!("Enter the 8-digit PIN shown on {addr}, or choose Trust there: ");
    let (tx, rx) = tokio::sync::oneshot::channel();
    std::thread::spawn(move || {
        let mut line = String::new();
        let _ = tx.send(io::stdin().read_line(&mut line).map(|_| line));
    });
    let pin: String = rx
        .await
        .context("PIN entry stopped")??
        .chars()
        .filter(|c| *c != '-' && !c.is_whitespace())
        .collect();
    ensure!(
        pin.len() == 8 && pin.bytes().all(|b| b.is_ascii_digit()),
        "first connection requires the receiver's 8-digit PIN"
    );
    Ok(pin)
}

async fn pair_with(
    dir: &Path,
    addr: SocketAddr,
    pin: impl Future<Output = Result<String>>,
) -> Result<Vec<u8>> {
    let path = device_path(dir, addr);
    ensure!(
        !path.try_exists()?,
        "already paired with {addr}; use run or explicitly forget this address first"
    );
    let mut stream = timeout(Duration::from_secs(8), TcpStream::connect(addr))
        .await
        .context("receiver connection timed out")?
        .context("pairing unavailable; check the receiver screen")?;
    let certs = timeout(EXCHANGE, swap_certificates(&mut stream, dir, false))
        .await
        .context("pairing timed out")??;
    let receiver = certs.receiver.clone();
    let mut roots = rustls::RootCertStore::empty();
    roots.add(rustls::pki_types::CertificateDer::from(receiver.clone()))?;
    let pin = tokio::select! {
        biased;
        choice=read_choice(&mut stream)=>{
            eprintln!();
            ensure!(choice? == BY_TRUST, "unexpected pairing message");
            None
        }
        pin=pin=>Some(pin?),
    };
    if let Some(pin) = pin {
        timeout(EXCHANGE, async {
            if let Some(proof) = exchange(&mut stream, certs, &pin, false).await? {
                proof.verify(&mut stream, b"receiver").await?;
                proof.send(&mut stream, b"client").await?;
                proof.verify(&mut stream, b"saved").await?;
            }
            Ok::<_, anyhow::Error>(())
        })
        .await
        .context("pairing timed out")??;
    }
    save(&path, &receiver)?;
    Ok(receiver)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn saving_trust_never_replaces_a_pin() {
        let dir = tempfile::tempdir().unwrap();
        let path = device_path(dir.path(), "127.0.0.1:4587".parse().unwrap());
        save(&path, b"original").unwrap();
        assert!(save(&path, b"other").is_err());
        assert_eq!(fs::read(path).unwrap(), b"original");
    }

    #[tokio::test]
    async fn retries_only_automatic_ports_that_are_unavailable() {
        use io::ErrorKind::{AddrInUse, AddrNotAvailable, PermissionDenied};
        let fixed = std::net::UdpSocket::bind("127.0.0.1:0")
            .and_then(|socket| socket.local_addr())
            .unwrap()
            .port();
        for (port, kind, failures, expected_calls, succeeds) in [
            (0, AddrInUse, 0, 1, true),
            (0, AddrInUse, 2, 3, true),
            (0, PermissionDenied, 2, 3, true),
            (0, AddrNotAvailable, 1, 1, false),
            (0, AddrInUse, usize::MAX, PORT_ATTEMPTS, false),
            (fixed, AddrInUse, 1, 1, false),
        ] {
            let mut calls = 0;
            let result = bind_pairing(SocketAddr::from(([127, 0, 0, 1], port)), |_| {
                calls += 1;
                if calls <= failures {
                    return Err(kind.into());
                }
                // Port 0 keeps the test itself free of the clash it covers.
                std::net::TcpListener::bind("127.0.0.1:0")
            });
            assert_eq!(result.is_ok(), succeeds, "{port} {kind:?} {failures}");
            assert_eq!(calls, expected_calls, "{port} {kind:?} {failures}");
        }
    }

    #[cfg(feature = "gui")]
    #[tokio::test]
    async fn pin_or_local_trust_pairs_alone() {
        #[derive(Debug, Clone, Copy)]
        enum Action {
            CorrectPin,
            WrongPin,
            Trust,
            Ban,
        }
        for (action, paired) in [
            (Action::CorrectPin, true),
            (Action::WrongPin, false),
            (Action::Trust, true),
            (Action::Ban, false),
        ] {
            let (server, client) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
            identity::init(client.path()).unwrap();
            let monitor = Monitor::default();
            let receiver = receiver(server.path(), "127.0.0.1:0".parse().unwrap()).unwrap();
            let addr = receiver.local_addr().unwrap();
            let observer = monitor.clone();
            let task = tokio::spawn(async move { receiver.authorize(&observer).await });
            let pin = async {
                let shown = loop {
                    let shown = monitor.snapshot();
                    if shown.pin.is_some() {
                        break shown;
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                };
                let correct = shown.pin.clone().unwrap();
                match action {
                    Action::CorrectPin => return Ok(correct),
                    Action::WrongPin if correct == "00000000" => return Ok("00000001".into()),
                    Action::WrongPin => return Ok("00000000".into()),
                    Action::Trust => monitor.decide(&shown, true),
                    Action::Ban => monitor.decide(&shown, false),
                }
                std::future::pending().await
            };
            let result = timeout(Duration::from_secs(5), pair_with(client.path(), addr, pin))
                .await
                .unwrap();
            assert_eq!(result.is_ok(), paired, "{action:?}: {result:?}");
            assert_eq!(
                server.path().join(CLIENT_FILE).exists(),
                paired,
                "{action:?}"
            );
            assert_eq!(
                device_path(client.path(), addr).exists(),
                paired,
                "{action:?}"
            );
            if paired {
                let (_, trusted) = task.await.unwrap().unwrap();
                assert_eq!(trusted, fs::read(client.path().join("cert.der")).unwrap());
            } else {
                task.abort();
            }
        }
    }

    #[cfg(feature = "gui")]
    #[tokio::test]
    async fn sender_cannot_claim_local_trust() {
        let (server, client) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        identity::init(client.path()).unwrap();
        let receiver = receiver(server.path(), "127.0.0.1:0".parse().unwrap()).unwrap();
        let addr = receiver.local_addr().unwrap();
        let task = tokio::spawn(async move { receiver.authorize(&Monitor::default()).await });
        let mut stream = TcpStream::connect(addr).await.unwrap();
        swap_certificates(&mut stream, client.path(), false)
            .await
            .unwrap();
        stream.write_u8(BY_TRUST).await.unwrap();
        assert!(read_choice(&mut stream).await.is_err());
        assert!(!server.path().join(CLIENT_FILE).exists());
        task.abort();
    }

    #[test]
    fn confirmation_binds_both_certificates_and_the_role() {
        let mut proof = Proof {
            key: hmac::Key::new(hmac::HMAC_SHA256, b"test-only"),
            client: vec![1],
            receiver: vec![2],
        };
        let tag = hmac::sign(&proof.key, &proof.message(b"client"));
        let accepts =
            |p: &Proof, role: &[u8]| hmac::verify(&p.key, &p.message(role), tag.as_ref()).is_ok();
        assert!(accepts(&proof, b"client"));
        assert!(!accepts(&proof, b"receiver"));
        assert!(!accepts(&proof, b"saved"));
        proof.client[0] = 3;
        assert!(!accepts(&proof, b"client"));
        proof.client[0] = 1;
        proof.receiver[0] = 4;
        assert!(!accepts(&proof, b"client"));
    }
}
