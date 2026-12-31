//! Bounded one-request Unix transport shared by the MCP gateway and broker.
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{future::Future, io, time::Duration};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::UnixListener,
    sync::Semaphore,
    time::timeout,
};

const MAX_FRAME: usize = 256 * 1024;
pub const CONNECTION_TIMEOUT: Duration = Duration::from_secs(3590);

/// A gateway request. `stream` states that the caller accepts progress frames.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Envelope<T> {
    pub stream: bool,
    pub request: T,
}

/// Any number of progress frames is followed by exactly one final frame.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Frame {
    Progress(serde_json::Value),
    Final(serde_json::Value),
}

pub async fn write_frame<T: Serialize>(
    socket: &mut (impl AsyncWrite + Unpin),
    value: &T,
) -> io::Result<()> {
    let encoded = serde_json::to_vec(value)?;
    if encoded.len() > MAX_FRAME {
        return Err(io::ErrorKind::InvalidData.into());
    }
    socket.write_u32(encoded.len() as u32).await?;
    socket.write_all(&encoded).await
}

pub async fn read_frame<T: DeserializeOwned>(
    socket: &mut (impl AsyncRead + Unpin),
) -> io::Result<T> {
    let length = socket.read_u32().await? as usize;
    if !(1..=MAX_FRAME).contains(&length) {
        return Err(io::ErrorKind::InvalidData.into());
    }
    let mut bytes = vec![0; length];
    socket.read_exact(&mut bytes).await?;
    Ok(serde_json::from_slice(&bytes)?)
}

/// One authenticated exchange. The listener may be inherited from systemd.
/// The passed peer UID is the local gateway's service UID, never request data.
pub async fn serve_one<Request, Response, Handle, Reply>(
    listener: &UnixListener,
    gateway_uid: u32,
    capacity: &Semaphore,
    handle: Handle,
) -> io::Result<()>
where
    Request: DeserializeOwned,
    Response: Serialize,
    Handle: FnOnce(Request) -> Reply,
    Reply: Future<Output = Response>,
{
    let (mut socket, _) = listener.accept().await?;
    if socket.peer_cred()?.uid() != gateway_uid {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    let _permit = capacity
        .try_acquire()
        .map_err(|_| io::ErrorKind::WouldBlock)?;
    timeout(CONNECTION_TIMEOUT, async {
        let request = read_frame(&mut socket).await?;
        let response = handle(request).await;
        write_frame(&mut socket, &response).await
    })
    .await
    .map_err(|_| io::Error::from(io::ErrorKind::TimedOut))?
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    #[tokio::test]
    async fn bounded_frames_round_trip() {
        let (mut left, mut right) = tokio::io::duplex(1024);
        let expected = json!({"operation":"list"});
        write_frame(&mut left, &expected).await.unwrap();
        assert_eq!(read_frame::<Value>(&mut right).await.unwrap(), expected);
        left.write_u32((MAX_FRAME + 1) as u32).await.unwrap();
        assert_eq!(
            read_frame::<Value>(&mut right).await.unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
    }
}
