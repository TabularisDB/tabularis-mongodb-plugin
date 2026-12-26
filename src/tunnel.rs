//! Reaches a server through a port the host forwards, without changing its name.
//!
//! For AWS SSM and Kubernetes the host opens a local port that leads to the
//! server. Connecting to `127.0.0.1` would fail the TLS hostname check, and the
//! driver cannot separate the name it checks from the address it dials. It can
//! use a SOCKS5 proxy, though, and then hands over the name unresolved: this one
//! accepts any name and always connects to the forwarded port.

use std::io;
use std::time::Duration;
use tokio::io::{copy_bidirectional, AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const LOOPBACK: &str = "127.0.0.1";

/// Starts the proxy and returns its port. It runs as long as the runtime.
pub async fn proxy_to(forwarded_port: u16) -> io::Result<u16> {
    let listener = TcpListener::bind((LOOPBACK, 0)).await?;
    let port = listener.local_addr()?.port();
    tokio::spawn(async move {
        loop {
            match listener.accept().await {
                Ok((client, _)) => {
                    tokio::spawn(serve(client, forwarded_port));
                }
                // Such as too many open files: it passes, the listener stays.
                Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
            }
        }
    });
    Ok(port)
}

/// Answers one SOCKS5 CONNECT request (RFC 1928, no authentication).
async fn serve(mut client: TcpStream, forwarded_port: u16) -> io::Result<()> {
    let [_version, methods] = read(&mut client).await?;
    skip(&mut client, methods).await?;
    client.write_all(&[5, 0]).await?;

    let [_version, _command, _reserved, address_type] = read(&mut client).await?;
    let address_length = match address_type {
        1 => 4,
        4 => 16,
        _ => read::<1>(&mut client).await?[0],
    };
    skip(&mut client, address_length).await?;
    let _port: [u8; 2] = read(&mut client).await?;

    let server = TcpStream::connect((LOOPBACK, forwarded_port)).await;
    let reply = if server.is_ok() { 0 } else { 5 };
    client
        .write_all(&[5, reply, 0, 1, 0, 0, 0, 0, 0, 0])
        .await?;
    copy_bidirectional(&mut client, &mut server?).await?;
    Ok(())
}

async fn read<const N: usize>(client: &mut TcpStream) -> io::Result<[u8; N]> {
    let mut bytes = [0; N];
    client.read_exact(&mut bytes).await?;
    Ok(bytes)
}

async fn skip(client: &mut TcpStream, length: u8) -> io::Result<()> {
    client
        .read_exact(&mut vec![0; usize::from(length)])
        .await
        .map(|_| ())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn any_name_leads_to_the_forwarded_port() {
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            let server = TcpListener::bind((LOOPBACK, 0)).await.unwrap();
            let proxy = proxy_to(server.local_addr().unwrap().port()).await.unwrap();

            let mut client = TcpStream::connect((LOOPBACK, proxy)).await.unwrap();
            client.write_all(&[5, 1, 0]).await.unwrap();
            assert_eq!(read(&mut client).await.unwrap(), [5, 0]);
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
}
