//! Reaches a server without changing its name.
//!
//! For AWS SSM and Kubernetes the host opens a local port that leads to the
//! server. Connecting to `127.0.0.1` would fail the TLS hostname check, and the
//! driver cannot separate the name it checks from the address it dials. It can
//! use a SOCKS5 proxy, though, and then hands over the name unresolved. This one
//! takes the route it is given, whatever the name.

use crate::legacy;
use fast_socks5::client::{Config, Socks5Stream};
use mongodb::options::Socks5Proxy;
use socket2::{SockRef, TcpKeepalive};
use std::io;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{copy_bidirectional, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::AbortHandle;
use tokio_rustls::rustls::pki_types::ServerName;
use tokio_rustls::TlsConnector;

const LOOPBACK: &str = "127.0.0.1";
const USER: &str = "tabularis";
const OPEN_TIMEOUT: Duration = Duration::from_secs(10);
/// The keepalive the driver sets on the connections it opens itself.
const KEEPALIVE: Duration = Duration::from_secs(120);

pub enum Route {
    Direct,
    /// A port the host forwards to the server.
    Port(u16),
    /// The proxy the host opens over SSH.
    Proxy(Socks5Proxy),
}

/// What happens to the messages on the way.
pub enum Mode {
    Untouched,
    /// See [`legacy`]. The connection to the server is encrypted here, because
    /// the relay has to read the messages.
    Legacy(Option<TlsConnector>),
}

trait Stream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Stream for T {}

/// The proxy runs until it is stopped or the process ends.
pub struct Proxy {
    port: u16,
    password: String,
    task: AbortHandle,
}

impl Proxy {
    pub async fn start(route: Route, mode: Mode) -> io::Result<Self> {
        let listener = TcpListener::bind((LOOPBACK, 0)).await?;
        let port = listener.local_addr()?.port();
        // Other programs on this computer can reach the port, too.
        let password = bson::Uuid::new().to_string();
        let way = Arc::new((route, mode, password.clone()));
        let task = tokio::spawn(async move {
            loop {
                match listener.accept().await {
                    Ok((client, _)) => {
                        let way = way.clone();
                        tokio::spawn(async move { serve(client, &way.0, &way.1, &way.2).await });
                    }
                    // Such as too many open files: it passes, the listener stays.
                    Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
                }
            }
        })
        .abort_handle();
        Ok(Self {
            port,
            password,
            task,
        })
    }

    pub fn settings(&self) -> Socks5Proxy {
        Socks5Proxy::builder()
            .host(LOOPBACK.to_string())
            .port(self.port)
            .authentication((USER.to_string(), self.password.clone()))
            .build()
    }

    pub fn stop(self) {
        self.task.abort();
    }
}

/// Answers one SOCKS5 CONNECT request (RFC 1928) with a password (RFC 1929).
async fn serve(
    mut client: TcpStream,
    route: &Route,
    mode: &Mode,
    password: &str,
) -> io::Result<()> {
    let [_version, methods] = read(&mut client).await?;
    if !take(&mut client, methods).await?.contains(&2) {
        return client.write_all(&[5, 0xff]).await;
    }
    client.write_all(&[5, 2]).await?;
    let [_version, length] = read(&mut client).await?;
    take(&mut client, length).await?;
    let [length] = read(&mut client).await?;
    if take(&mut client, length).await? != password.as_bytes() {
        return client.write_all(&[1, 1]).await;
    }
    client.write_all(&[1, 0]).await?;

    let [_version, _command, _reserved, address_type] = read(&mut client).await?;
    let host = match address_type {
        1 => std::net::Ipv4Addr::from(read::<4>(&mut client).await?).to_string(),
        4 => std::net::Ipv6Addr::from(read::<16>(&mut client).await?).to_string(),
        _ => {
            let [length] = read(&mut client).await?;
            String::from_utf8_lossy(&take(&mut client, length).await?).into_owned()
        }
    };
    let port = u16::from_be_bytes(read(&mut client).await?);

    // A dead tunnel can accept a connection and never answer.
    let server = tokio::time::timeout(OPEN_TIMEOUT, open(route, mode, &host, port))
        .await
        .unwrap_or_else(|_| Err(io::ErrorKind::TimedOut.into()));
    let reply = if server.is_ok() { 0 } else { 5 };
    client
        .write_all(&[5, reply, 0, 1, 0, 0, 0, 0, 0, 0])
        .await?;
    match mode {
        Mode::Untouched => copy_bidirectional(&mut client, &mut server?)
            .await
            .map(|_| ()),
        Mode::Legacy(_) => legacy::relay(client, server?).await,
    }
}

async fn open(route: &Route, mode: &Mode, host: &str, port: u16) -> io::Result<Box<dyn Stream>> {
    let server: Box<dyn Stream> = match route {
        Route::Direct => {
            let stream = TcpStream::connect((host, port)).await?;
            stream.set_nodelay(true)?;
            let keepalive = TcpKeepalive::new().with_time(KEEPALIVE);
            SockRef::from(&stream).set_tcp_keepalive(&keepalive)?;
            Box::new(stream)
        }
        Route::Port(forwarded) => Box::new(TcpStream::connect((LOOPBACK, *forwarded)).await?),
        Route::Proxy(proxy) => {
            let address = (proxy.host.as_str(), proxy.port.unwrap_or(1080));
            let (host, config) = (host.to_string(), Config::default());
            let stream = match proxy.authentication.clone() {
                Some((user, password)) => {
                    Socks5Stream::connect_with_password(address, host, port, user, password, config)
                        .await
                }
                None => Socks5Stream::connect(address, host, port, config).await,
            };
            Box::new(stream.map_err(io::Error::other)?)
        }
    };
    match mode {
        Mode::Legacy(Some(tls)) => {
            let name = ServerName::try_from(host.to_string()).map_err(io::Error::other)?;
            Ok(Box::new(tls.connect(name, server).await?))
        }
        _ => Ok(server),
    }
}

async fn read<const N: usize>(client: &mut TcpStream) -> io::Result<[u8; N]> {
    let mut bytes = [0; N];
    client.read_exact(&mut bytes).await?;
    Ok(bytes)
}

async fn take(client: &mut TcpStream, length: u8) -> io::Result<Vec<u8>> {
    let mut bytes = vec![0; usize::from(length)];
    client.read_exact(&mut bytes).await?;
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn log_in(proxy: &Proxy, password: &str) -> (TcpStream, u8) {
        let mut client = TcpStream::connect((LOOPBACK, proxy.port)).await.unwrap();
        client.write_all(&[5, 1, 2]).await.unwrap();
        assert_eq!(read(&mut client).await.unwrap(), [5, 2]);
        let login = [&[1, 1, b'u', password.len() as u8], password.as_bytes()].concat();
        client.write_all(&login).await.unwrap();
        let [_version, refused] = read(&mut client).await.unwrap();
        (client, refused)
    }

    #[test]
    fn any_name_leads_to_the_forwarded_port() {
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            let server = TcpListener::bind((LOOPBACK, 0)).await.unwrap();
            let route = Route::Port(server.local_addr().unwrap().port());
            let proxy = Proxy::start(route, Mode::Untouched).await.unwrap();

            let (mut client, refused) = log_in(&proxy, &proxy.password).await;
            assert_eq!(refused, 0);
            client
                .write_all(b"\x05\x01\x00\x03\x07db.test\x69\x89")
                .await
                .unwrap();
            assert_eq!(read::<10>(&mut client).await.unwrap()[1], 0);

            let (mut server, _) = server.accept().await.unwrap();
            client.write_all(b"ping").await.unwrap();
            assert_eq!(&read::<4>(&mut server).await.unwrap(), b"ping");
        });
    }

    #[test]
    fn other_programs_cannot_use_the_proxy() {
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            let proxy = Proxy::start(Route::Port(1), Mode::Untouched).await.unwrap();
            assert_eq!(log_in(&proxy, "guess").await.1, 1);

            let mut client = TcpStream::connect((LOOPBACK, proxy.port)).await.unwrap();
            client.write_all(&[5, 1, 0]).await.unwrap();
            assert_eq!(read(&mut client).await.unwrap(), [5, 0xff]);
        });
    }

    #[test]
    fn a_stopped_proxy_closes_its_port() {
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            let proxy = Proxy::start(Route::Port(1), Mode::Untouched).await.unwrap();
            let port = proxy.port;
            proxy.stop();
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert!(TcpStream::connect((LOOPBACK, port)).await.is_err());
        });
    }
}
