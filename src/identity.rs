use anyhow::{Result, ensure};
use quinn::{
    Endpoint,
    crypto::rustls::{QuicClientConfig, QuicServerConfig},
};
use rustls::{
    RootCertStore,
    pki_types::{CertificateDer, PrivatePkcs8KeyDer},
};
use std::{fs, net::SocketAddr, path::Path, sync::Arc, time::Duration};

const NAME: &str = "airload.local";
const ALPN: &[u8] = b"airload/1";

pub fn init(dir: &Path) -> Result<()> {
    let mut builder = fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder.recursive(true).create(dir)?;
    let key_path = dir.join("key.der");
    let cert_path = dir.join("cert.der");
    if !key_path.try_exists()? && !cert_path.try_exists()? {
        let pair = rcgen::generate_simple_self_signed(vec![NAME.into()])?;
        let mut key = fs::OpenOptions::new();
        key.create_new(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            key.mode(0o600);
        }
        use std::io::Write;
        key.open(&key_path)?
            .write_all(&pair.signing_key.serialize_der())?;
        fs::File::create_new(&cert_path)?.write_all(pair.cert.der())?;
    }
    ensure!(
        key_path.is_file() && cert_path.is_file(),
        "incomplete identity at {}",
        dir.display()
    );
    Ok(())
}

pub fn configure(ep: &mut Endpoint, dir: &Path, peer: &[u8], server: bool) -> Result<()> {
    let cert = CertificateDer::from(fs::read(dir.join("cert.der"))?);
    let key = PrivatePkcs8KeyDer::from(fs::read(dir.join("key.der"))?);
    let mut roots = RootCertStore::empty();
    roots.add(CertificateDer::from(peer.to_vec()))?;
    let mut transport = quinn::TransportConfig::default();
    transport
        .keep_alive_interval(Some(Duration::from_secs(3)))
        .max_idle_timeout(Some(Duration::from_secs(15).try_into()?))
        .max_concurrent_uni_streams(0u8.into());
    let alpn = vec![ALPN.to_vec()];
    // Use Quinn’s ring backend for portable builds without a CMake dependency.
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    if server {
        let verifier = rustls::server::WebPkiClientVerifier::builder_with_provider(
            Arc::new(roots),
            provider.clone(),
        )
        .build()?;
        let mut tls = rustls::ServerConfig::builder_with_provider(provider)
            .with_protocol_versions(&[&rustls::version::TLS13])?
            .with_client_cert_verifier(verifier)
            .with_single_cert(vec![cert], key.into())?;
        tls.alpn_protocols = alpn;
        let mut cfg = quinn::ServerConfig::with_crypto(Arc::new(QuicServerConfig::try_from(tls)?));
        cfg.transport_config(Arc::new(transport));
        ep.set_server_config(Some(cfg));
    } else {
        let mut tls = rustls::ClientConfig::builder_with_provider(provider)
            .with_protocol_versions(&[&rustls::version::TLS13])?
            .with_root_certificates(roots)
            .with_client_auth_cert(vec![cert], key.into())?;
        tls.alpn_protocols = alpn;
        let mut cfg = quinn::ClientConfig::new(Arc::new(QuicClientConfig::try_from(tls)?));
        cfg.transport_config(Arc::new(transport));

        ep.set_default_client_config(cfg);
    }
    Ok(())
}
pub async fn connect(ep: &Endpoint, device: SocketAddr) -> Result<quinn::Connection> {
    Ok(ep.connect(device, NAME)?.await?)
}

// TLS verifies possession of the private key. Additionally require the exact
// paired leaf, even if the peer sent a valid chain under the same trust root.
pub fn check_pin(conn: &quinn::Connection, expected: &[u8]) -> Result<()> {
    let chain = conn
        .peer_identity()
        .and_then(|id| id.downcast::<Vec<CertificateDer<'static>>>().ok());
    ensure!(
        chain.as_ref().and_then(|c| c.first()).map(|c| c.as_ref()) == Some(expected),
        "certificate differs from paired identity"
    );
    Ok(())
}
