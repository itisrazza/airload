//! TCP forwarding over an authenticated QUIC connection.

use anyhow::{Context, Result, anyhow, bail};
use quinn::Connection;
use serde::{Deserialize, Serialize};
use std::net::{IpAddr, SocketAddr};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    task::JoinSet,
};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Tunnel {
    pub reverse: bool,
    pub listen: SocketAddr,
    pub target: SocketAddr,
}

/// Parse `tcp:<listen-port>:<target-host>:<target-port>`.
///
/// Listeners are deliberately restricted to IPv4/IPv6 loopback addresses. The
/// target must also resolve to a loopback IP address.
pub fn parse(s: &str, reverse: bool) -> Result<Tunnel> {
    let body = s
        .strip_prefix("tcp:")
        .context("tunnel must start with tcp:")?;
    let (listen_port, target, target_port) = if let Some((lp, rest)) = body.split_once(':') {
        // IPv6 literals are bracketed, so the remaining final colon is the port.
        let (host, tp) = rest
            .rsplit_once(':')
            .context("expected tcp:<listen-port>:<target-host>:<target-port>")?;
        (lp, host, tp)
    } else {
        bail!("expected tcp:<listen-port>:<target-host>:<target-port>")
    };
    let listen_port: u16 = listen_port.parse().context("invalid listen port")?;
    let target_port: u16 = target_port.parse().context("invalid target port")?;
    if listen_port == 0 || target_port == 0 {
        bail!("ports must be between 1 and 65535");
    }
    let target_ip: IpAddr = target
        .parse()
        .context("target must be a literal loopback IP address")?;
    if !target_ip.is_loopback() {
        bail!("target address must be loopback");
    }
    let listen = SocketAddr::new(
        if target_ip.is_ipv4() {
            IpAddr::from([127, 0, 0, 1])
        } else {
            IpAddr::from([0, 0, 0, 0, 0, 0, 0, 1])
        },
        listen_port,
    );
    let target = SocketAddr::new(target_ip, target_port);
    Ok(Tunnel {
        reverse,
        listen,
        target,
    })
}

fn validate(tunnels: &[Tunnel]) -> Result<()> {
    if tunnels.len() > 32 {
        bail!("too many tunnels");
    }
    for (i, t) in tunnels.iter().enumerate() {
        if !t.listen.ip().is_loopback() || t.listen.port() == 0 {
            bail!("tunnel {i} listen address must be a loopback address with a nonzero port");
        }
        if !t.target.ip().is_loopback() || t.target.port() == 0 {
            bail!("tunnel {i} target address must be a loopback address with a nonzero port");
        }
    }
    Ok(())
}

/// Start the local TCP listeners and QUIC stream receiver for this endpoint.
///
/// A tunnel with `reverse == true` listens on the server; otherwise it listens
/// on the client. The opposite endpoint connects each received stream to the
/// tunnel's target address. The caller owns the returned set: dropping it
/// aborts listeners and their connection tasks.
pub async fn start(conn: Connection, tunnels: &[Tunnel], server: bool) -> Result<JoinSet<()>> {
    validate(tunnels)?;
    let mut listeners = Vec::new();
    for (index, tunnel) in tunnels.iter().enumerate() {
        if tunnel.reverse == server {
            let listener = TcpListener::bind(tunnel.listen)
                .await
                .with_context(|| format!("binding tunnel {index} listener at {}", tunnel.listen))?;
            listeners.push((index as u32, listener));
        }
    }

    let mut tasks = JoinSet::new();
    for (index, listener) in listeners {
        let conn = conn.clone();
        tasks.spawn(async move {
            let mut children = JoinSet::new();
            loop {
                tokio::select! {
                    accepted = listener.accept(), if children.len() < 64 => match accepted {
                        Ok((tcp, _)) => {
                            let conn = conn.clone();
                            children.spawn(async move { let _ = relay_from_listener(conn, tcp, index).await; });
                        }
                        Err(_) => break,
                    },
                    _ = children.join_next(), if !children.is_empty() => {}
                }
            }
        });
    }

    // Only the endpoint without the listener accepts streams and dials targets.
    // The first bidirectional stream is reserved by the caller for control.
    if tunnels.iter().any(|t| t.reverse != server) {
        let conn = conn.clone();
        let targets: Vec<Option<SocketAddr>> = tunnels
            .iter()
            .map(|t| (t.reverse != server).then_some(t.target))
            .collect();
        tasks.spawn(async move {
            let mut children = JoinSet::new();
            loop {
                tokio::select! {
                    incoming = conn.accept_bi() => match incoming {
                        Ok((send, recv)) => {
                            let targets = targets.clone();
                            children.spawn(async move { let _ = relay_to_target(send, recv, targets).await; });
                        }
                        Err(_) => break,
                    },
                    _ = children.join_next(), if !children.is_empty() => {}
                }
            }
        });
    }
    Ok(tasks)
}

async fn relay_from_listener(conn: Connection, mut tcp: TcpStream, index: u32) -> Result<()> {
    let (mut send, mut recv) = conn.open_bi().await.context("opening QUIC tunnel stream")?;
    send.write_u32(index)
        .await
        .context("writing tunnel index")?;
    bridge(&mut tcp, &mut send, &mut recv).await
}

async fn relay_to_target(
    mut send: quinn::SendStream,
    mut recv: quinn::RecvStream,
    targets: Vec<Option<SocketAddr>>,
) -> Result<()> {
    let index = recv.read_u32().await.context("reading tunnel index")?;
    let target = targets
        .get(index as usize)
        .copied()
        .flatten()
        .ok_or_else(|| anyhow!("invalid tunnel index {index}"))?;
    let mut tcp = TcpStream::connect(target)
        .await
        .with_context(|| format!("connecting tunnel target {target}"))?;
    bridge(&mut tcp, &mut send, &mut recv).await
}

async fn bridge(
    tcp: &mut TcpStream,
    send: &mut quinn::SendStream,
    recv: &mut quinn::RecvStream,
) -> Result<()> {
    let (mut tcp_read, mut tcp_write) = tcp.split();
    let upstream = async {
        tokio::io::copy(&mut tcp_read, send).await?;
        send.shutdown().await
    };
    let downstream = async {
        tokio::io::copy(recv, &mut tcp_write).await?;
        tcp_write.shutdown().await
    };
    tokio::try_join!(upstream, downstream)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_loopback_tcp_tunnel() {
        let t = parse("tcp:6007:127.0.0.1:7000", true).unwrap();
        assert_eq!(t.listen, "127.0.0.1:6007".parse().unwrap());
        assert_eq!(t.target, "127.0.0.1:7000".parse().unwrap());
        assert!(t.reverse);
    }

    #[test]
    fn rejects_non_loopback_and_bad_syntax() {
        assert!(parse("tcp:6007:8.8.8.8:7000", false).is_err());
        assert!(parse("udp:6007:127.0.0.1:7000", false).is_err());
        assert!(parse("tcp:0:127.0.0.1:7000", false).is_err());
    }

    #[test]
    fn validates_deserialized_addresses() {
        let t = Tunnel {
            reverse: false,
            listen: "0.0.0.0:6007".parse().unwrap(),
            target: "127.0.0.1:7000".parse().unwrap(),
        };
        assert!(validate(&[t]).is_err());
    }
}
