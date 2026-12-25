//! First-use enrollment only. No deployment messages are accepted over TCP.
//! SPAKE2 authenticates the PIN. Bind the public certificates to that exchange
//! with role-specific confirmation tags before enabling mutual TLS over QUIC.
use crate::{identity, monitor::Monitor};
use anyhow::{Context, Result, ensure};
use ring::{
    hmac,
    rand::{SecureRandom, SystemRandom},
};
use spake2::{Ed25519Group, Identity, Password, Spake2};
use std::{
    fs,
    io::{IsTerminal, Write},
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
const MAGIC: &[u8] = b"Airload/pair/1";
const MAX_CERT: usize = 4096;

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

async fn exchange(s: &mut TcpStream, dir: &Path, pin: &str, receiver: bool) -> Result<Proof> {
    let local = fs::read(dir.join("cert.der"))?;
    ensure!(
        (1..=MAX_CERT).contains(&local.len()),
        "invalid local certificate size"
    );
    let password = Password::new(pin.as_bytes());
    let a = Identity::new(b"Airload/pair/1/client");
    let b = Identity::new(b"Airload/pair/1/receiver");
    let (state, outgoing) = if receiver {
        Spake2::<Ed25519Group>::start_b(&password, &a, &b)
    } else {
        Spake2::<Ed25519Group>::start_a(&password, &a, &b)
    };
    s.write_all(MAGIC).await?;
    s.write_all(&outgoing).await?;
    s.write_u16(local.len() as u16).await?;
    s.write_all(&local).await?;
    let mut magic = [0; MAGIC.len()];
    s.read_exact(&mut magic).await?;
    ensure!(magic == MAGIC, "unexpected pairing protocol");
    let mut incoming = vec![0; outgoing.len()];
    s.read_exact(&mut incoming).await?;
    let len = s.read_u16().await? as usize;
    ensure!(
        (1..=MAX_CERT).contains(&len),
        "invalid peer certificate size"
    );
    let mut remote = vec![0; len];
    s.read_exact(&mut remote).await?;
    let secret = state
        .finish(&incoming)
        .map_err(|_| anyhow::anyhow!("invalid pairing exchange"))?;
    let key = hmac::Key::new(hmac::HMAC_SHA256, &secret);
    let (client, receiver) = if receiver {
        (remote, local)
    } else {
        (local, remote)
    };
    Ok(Proof {
        key,
        client,
        receiver,
    })
}

pub struct Receiver {
    dir: PathBuf,
    ep: quinn::Endpoint,
    known: Option<Vec<u8>>,
    terminal: bool,
}

pub fn receiver(dir: &Path, bind: SocketAddr) -> Result<Receiver> {
    identity::init(dir)?;
    let path = dir.join(CLIENT_FILE);
    let mut ep = quinn::Endpoint::client(bind)?;
    let known = if path.try_exists()? {
        let peer = fs::read(path)?;
        identity::configure(&mut ep, dir, &peer, true)?;
        Some(peer)
    } else {
        None
    };
    Ok(Receiver {
        dir: dir.to_owned(),
        ep,
        known,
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

    async fn enroll(&mut self, monitor: &Monitor) -> Result<Vec<u8>> {
        let listener = TcpListener::bind(self.local_addr()?)
            .await
            .context("cannot bind pairing TCP port")?;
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
            // A ban can interrupt either the PIN exchange or the approval wait.
            // Use a dedicated decision channel so GUI notifications cannot steal it.
            let handshake = async {
                let proof = exchange(&mut stream, &self.dir, &pin, true).await?;
                proof.send(&mut stream, b"receiver").await?;
                proof.verify(&mut stream, b"client").await?;
                if !self.terminal {
                    let mut byte = [0];
                    tokio::select! {
                        biased;
                        _=stream.read(&mut byte)=>anyhow::bail!("sender disconnected"),
                        result=decision.wait_for(|v| *v==Some(true))=>{result.context("request cancelled")?;}
                    }
                }
                Ok::<_, anyhow::Error>(proof)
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
            let proof = match result {
                Ok(proof) => proof,
                Err(e) if self.terminal => return Err(e),
                Err(_) => {
                    monitor.record(format!("Pairing ended for {ip}"));
                    continue;
                }
            };
            identity::configure(&mut self.ep, &self.dir, &proof.client, true)?;
            save(&self.dir.join(CLIENT_FILE), &proof.client)?;
            proof.send(&mut stream, b"saved").await?;
            monitor.record(format!("Paired with {ip}"));
            return Ok(proof.client);
        }
    }

    pub async fn authorize(mut self, monitor: &Monitor) -> Result<(quinn::Endpoint, Vec<u8>)> {
        let peer = if let Some(peer) = self.known.take() {
            peer
        } else if self.terminal {
            timeout(WINDOW, self.enroll(monitor))
                .await
                .context("pairing PIN expired")??
        } else {
            self.enroll(monitor).await?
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
    let path = device_path(dir, addr);
    ensure!(
        !path.try_exists()?,
        "already paired with {addr}; use run or explicitly forget this address first"
    );
    let mut stream = timeout(Duration::from_secs(8), TcpStream::connect(addr))
        .await
        .context("receiver connection timed out")?
        .context("pairing unavailable; check the receiver PIN screen")?;
    let pin = if std::io::stdin().is_terminal() {
        rpassword::prompt_password(format!("Enter the 8-digit PIN shown on {addr}: "))?
    } else {
        let mut line = String::new();
        std::io::stdin().read_line(&mut line)?;
        line.trim().to_owned()
    };
    let pin: String = pin
        .chars()
        .filter(|c| *c != '-' && !c.is_whitespace())
        .collect();
    ensure!(
        pin.len() == 8 && pin.bytes().all(|b| b.is_ascii_digit()),
        "first connection requires the receiver's 8-digit PIN"
    );
    timeout(EXCHANGE, async {
        let proof = exchange(&mut stream, dir, &pin, false).await?;
        proof.verify(&mut stream, b"receiver").await?;
        let mut roots = rustls::RootCertStore::empty();
        roots.add(rustls::pki_types::CertificateDer::from(
            proof.receiver.clone(),
        ))?;
        proof.send(&mut stream, b"client").await?;
        proof.verify(&mut stream, b"saved").await?;
        save(&path, &proof.receiver)?;
        Ok(proof.receiver)
    })
    .await
    .context("pairing timed out")?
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
