//! Lets the driver talk to Amazon DocumentDB 4.0.
//!
//! The server introduces itself with a protocol version the driver refuses,
//! although it understands every command this plugin sends. The relay raises
//! that one number in the answers to `hello`; all other messages pass untouched.

use futures::future::{select, Either};
use std::collections::HashSet;
use std::io;
use std::pin::pin;
use std::sync::Mutex;
use tokio::io::{split, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

/// The version of DocumentDB 4.0, and the lowest one the driver accepts.
pub const REPORTED: i32 = 7;
const ACCEPTED: i32 = 9;

const HEADER: usize = 16;
const MAX_MESSAGE: usize = 64 * 1024 * 1024;

pub async fn relay<D, S>(driver: D, server: S) -> io::Result<()>
where
    D: AsyncRead + AsyncWrite,
    S: AsyncRead + AsyncWrite,
{
    let (mut from_driver, mut to_driver) = split(driver);
    let (mut from_server, mut to_server) = split(server);
    let greetings = Mutex::new(HashSet::new());

    let requests = async {
        while let Some(message) = read_message(&mut from_driver).await? {
            if is_greeting(&message) {
                greetings.lock().unwrap().insert(int(&message, 4));
            }
            to_server.write_all(&message).await?;
            to_server.flush().await?;
        }
        to_server.shutdown().await
    };
    let answers = async {
        while let Some(mut message) = read_message(&mut from_server).await? {
            if greetings.lock().unwrap().remove(&int(&message, 8)) {
                raise_version(&mut message);
            }
            to_driver.write_all(&message).await?;
        }
        to_driver.shutdown().await
    };
    // When one side is done, the other has nothing left to wait for.
    let (requests, answers) = (pin!(requests), pin!(answers));
    let (Either::Left((result, _)) | Either::Right((result, _))) = select(requests, answers).await;
    result
}

/// One message with its header, `None` when the other side is done.
async fn read_message(from: &mut (impl AsyncRead + Unpin)) -> io::Result<Option<Vec<u8>>> {
    let mut message = vec![0; HEADER];
    match from.read_exact(&mut message).await {
        Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
        result => result?,
    };
    let length = usize::try_from(int(&message, 0)).unwrap_or(0);
    if !(HEADER..=MAX_MESSAGE).contains(&length) {
        return Err(io::ErrorKind::InvalidData.into());
    }
    message.resize(length, 0);
    from.read_exact(&mut message[HEADER..]).await?;
    Ok(Some(message))
}

fn int(message: &[u8], at: usize) -> i32 {
    i32::from_le_bytes(message[at..at + 4].try_into().unwrap())
}

/// Whether the command, the first key of the document, is a `hello`.
fn is_greeting(message: &[u8]) -> bool {
    let body = &message[HEADER..];
    let document = match int(message, 12) {
        // OP_MSG: flags, section kind.
        2013 => body.get(5..),
        // OP_QUERY: flags, collection name, two counters.
        2004 => body
            .get(4..)
            .and_then(|rest| rest.iter().position(|byte| *byte == 0))
            .and_then(|name| body.get(4 + name + 1 + 8..)),
        _ => None,
    };
    let command = document
        .and_then(|document| document.get(5..))
        .unwrap_or(&[]);
    [&b"hello\0"[..], b"isMaster\0", b"ismaster\0"]
        .iter()
        .any(|name| command.starts_with(name))
}

fn raise_version(message: &mut [u8]) {
    const FIELD: &[u8] = b"\x10maxWireVersion\0";
    let found = message.windows(FIELD.len()).position(|part| part == FIELD);
    let Some(value) = found.and_then(|at| message.get_mut(at + FIELD.len()..)) else {
        return;
    };
    if value.len() >= 4 && int(value, 0) == REPORTED {
        value[..4].copy_from_slice(&ACCEPTED.to_le_bytes());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bson::{doc, Document};

    fn message(id: i32, answers: i32, document: Document) -> Vec<u8> {
        let mut body = vec![0; 5];
        document.to_writer(&mut body).unwrap();
        let length = (HEADER + body.len()) as i32;
        let header = [length, id, answers, 2013].map(i32::to_le_bytes).concat();
        [header, body].concat()
    }

    #[test]
    fn only_the_answer_to_a_greeting_changes() {
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            let (mut driver, driver_side) = tokio::io::duplex(4096);
            let (mut server, server_side) = tokio::io::duplex(4096);
            tokio::spawn(relay(driver_side, server_side));
            let old = doc! { "maxWireVersion": REPORTED };

            for (id, command, expected) in [
                (1, doc! { "hello": 1 }, doc! { "maxWireVersion": ACCEPTED }),
                // User data with the same field must arrive as it is.
                (2, doc! { "find": "hello" }, old.clone()),
            ] {
                let request = message(id, 0, command);
                driver.write_all(&request).await.unwrap();
                assert_eq!(read_message(&mut server).await.unwrap(), Some(request));
                let answer = message(9, id, old.clone());
                server.write_all(&answer).await.unwrap();
                let received = read_message(&mut driver).await.unwrap();
                assert_eq!(received, Some(message(9, id, expected)));
            }
        });
    }
}
