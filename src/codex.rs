use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    fs, io,
    os::unix::fs::{FileTypeExt, MetadataExt},
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::UnixStream,
    sync::{mpsc, oneshot},
    time::timeout,
};
use tokio_tungstenite::{
    WebSocketStream, client_async_with_config,
    tungstenite::{Message, protocol::WebSocketConfig},
};

const RPC_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Debug)]
pub enum Error {
    Io(io::Error),
    AmbiguousSocket,
    InvalidPeer,
    Timeout,
    Busy,
    Disconnected,

    Protocol,
    ThreadNotLoaded,
    ThreadNotIdle,
    QueueNotEmpty,
    TestSandboxRequired,
    Rpc(i64),
    EventOverflow,
}

impl From<io::Error> for Error {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

type Reply = oneshot::Sender<Result<Value, Error>>;

enum Command {
    Call(&'static str, Value, Reply),
    Notice(&'static str),
}

#[derive(Clone)]
pub struct Client(mpsc::Sender<Command>);

pub struct Session {
    pub user_agent: String,
    pub client: Client,
    pub notifications: mpsc::Receiver<Value>,
    pub stopped: oneshot::Receiver<Error>,
}

impl Client {
    pub async fn call(&self, method: &'static str, params: Value) -> Result<Value, Error> {
        let (reply, answer) = oneshot::channel();
        self.0
            .try_send(Command::Call(method, params, reply))
            .map_err(|error| match error {
                mpsc::error::TrySendError::Full(_) => Error::Busy,
                mpsc::error::TrySendError::Closed(_) => Error::Disconnected,
            })?;
        timeout(RPC_TIMEOUT, answer)
            .await
            .map_err(|_| Error::Timeout)?
            .map_err(|_| Error::Disconnected)?
    }
}

impl Session {
    pub async fn connect(
        directory: &Path,
        expected_binary: &Path,
        uid: u32,
    ) -> Result<Self, Error> {
        let directory_metadata = fs::symlink_metadata(directory)?;
        if !directory_metadata.is_dir()
            || directory_metadata.uid() != uid
            || directory_metadata.mode() & 0o077 != 0
        {
            return Err(Error::InvalidPeer);
        }
        let executable = expected_binary.canonicalize()?;
        let mut selected = None;
        for entry in fs::read_dir(directory)?.take(256) {
            let path = entry?.path();
            let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
                continue;
            };
            if name.len() != 64 || !name.bytes().all(|byte| byte.is_ascii_hexdigit()) {
                continue;
            }
            let metadata = fs::symlink_metadata(&path)?;
            if !metadata.file_type().is_socket()
                || metadata.uid() != uid
                || metadata.mode() & 0o077 != 0
            {
                continue;
            }
            let Ok(stream) = timeout(Duration::from_millis(250), UnixStream::connect(&path))
                .await
                .map_err(|_| Error::Timeout)
                .and_then(|result| result.map_err(Error::from))
            else {
                continue;
            };
            if !managed_peer(&stream, uid, &executable)? {
                continue;
            }
            if selected.replace(stream).is_some() {
                return Err(Error::AmbiguousSocket);
            }
        }
        let stream = selected.ok_or(Error::AmbiguousSocket)?;
        let config = WebSocketConfig::default()
            .max_message_size(Some(8 * 1024 * 1024))
            .max_frame_size(Some(8 * 1024 * 1024));
        let (socket, _) = timeout(
            RPC_TIMEOUT,
            client_async_with_config("ws://localhost/", stream, Some(config)),
        )
        .await
        .map_err(|_| Error::Timeout)?
        .map_err(|_| Error::Protocol)?;
        let (commands, incoming) = mpsc::channel(32);
        let (events, notifications) = mpsc::channel(512);
        let (done, stopped) = oneshot::channel();
        tokio::spawn(async move {
            let _ = done.send(pump(socket, incoming, events).await);
        });
        let client = Client(commands);
        let result = client
            .call(
                "initialize",
                json!({
                    "clientInfo": {"name": "agent-bridge", "version": env!("CARGO_PKG_VERSION")},
                    "capabilities": {"experimentalApi": true}
                }),
            )
            .await?;
        let user_agent = result["userAgent"]
            .as_str()
            .ok_or(Error::Protocol)?
            .to_owned();
        client
            .0
            .send(Command::Notice("initialized"))
            .await
            .map_err(|_| Error::Disconnected)?;
        // No version allowlist. Check the basic protocol here, then validate
        // each optional RPC and its response only when that feature is used.
        let loaded = client
            .call("thread/loaded/list", json!({"limit":1}))
            .await?;
        if !loaded["data"].is_array() {
            return Err(Error::Protocol);
        }
        Ok(Self {
            user_agent,
            client,
            notifications,
            stopped,
        })
    }
}

fn managed_peer(stream: &UnixStream, uid: u32, executable: &Path) -> Result<bool, Error> {
    let credentials = stream.peer_cred()?;
    let Some(pid) = credentials.pid() else {
        return Ok(false);
    };
    if credentials.uid() != uid {
        return Ok(false);
    }
    let proc = PathBuf::from(format!("/proc/{pid}"));
    let Ok(actual) = fs::read_link(proc.join("exe")) else {
        return Ok(false);
    };
    if actual != executable {
        return Ok(false);
    }
    let Ok(argv) = fs::read(proc.join("cmdline")) else {
        return Ok(false);
    };
    let args: Vec<_> = argv.split(|byte| *byte == 0).collect();
    Ok(args.contains(&b"app-server".as_slice()) && args.contains(&b"--managed-daemon".as_slice()))
}

async fn pump<S: AsyncRead + AsyncWrite + Unpin>(
    socket: WebSocketStream<S>,
    mut commands: mpsc::Receiver<Command>,
    notifications: mpsc::Sender<Value>,
) -> Error {
    let (mut writer, mut reader) = socket.split();
    let mut pending = HashMap::<u64, Reply>::new();
    let mut last_id = 0_u64;
    loop {
        tokio::select! {
            command = commands.recv() => {
                let Some(command) = command else { return Error::Disconnected; };
                pending.retain(|_, reply| !reply.is_closed());
                let value = match command {
                    Command::Notice(method) => json!({"method": method}),
                    Command::Call(method, params, reply) => {
                        if pending.len() >= 32 {
                            let _ = reply.send(Err(Error::Busy));
                            continue;
                        }
                        let Some(id) = last_id.checked_add(1) else { return Error::Protocol };
                        last_id = id;
                        pending.insert(id, reply);
                        json!({"id": id, "method": method, "params": params})
                    }
                };
                if !matches!(timeout(RPC_TIMEOUT, writer.send(Message::text(value.to_string()))).await, Ok(Ok(()))) {
                    return Error::Disconnected;
                }
            }
            message = reader.next() => match message {
                Some(Ok(Message::Text(text))) => {
                    let Ok(value) = serde_json::from_str::<Value>(&text) else { return Error::Protocol };
                    if value.get("method").is_some() {
                        if notifications.try_send(value).is_err() { return Error::EventOverflow; }
                    } else if let Some(id) = value.get("id").and_then(Value::as_u64)
                        && let Some(reply) = pending.remove(&id)
                    {
                        let result = if let Some(error) = value.get("error") {
                            Err(Error::Rpc(error["code"].as_i64().unwrap_or(-32603)))
                        } else {
                            value.get("result").cloned().ok_or(Error::Protocol)
                        };
                        let _ = reply.send(result);
                    }
                }
                Some(Ok(Message::Ping(_))) => {
                    if !matches!(timeout(RPC_TIMEOUT, writer.flush()).await, Ok(Ok(()))) {
                        return Error::Disconnected;
                    }
                }
                Some(Ok(Message::Pong(_))) => {}
                Some(Ok(Message::Binary(_))) => return Error::Protocol,
                _ => return Error::Disconnected,
            }
        }
    }
}

/// An attachment is bound to this Client's connection. Reconnecting requires a new attachment.
pub struct AttachedThread {
    pub(crate) client: Client,
    pub(crate) id: String,
}

#[derive(Debug, PartialEq, Eq)]
pub enum InputEvidence {
    Exclusive,
    Mixed,
    Unknown,
}

pub fn input_evidence(items: &[Value], client_message_id: &str, complete: bool) -> InputEvidence {
    let mut matching = 0;
    let mut foreign = false;
    for item in items {
        if item.get("type").and_then(Value::as_str) == Some("userMessage") {
            if item.get("clientId").and_then(Value::as_str) == Some(client_message_id) {
                matching += 1;
            } else {
                foreign = true;
            }
        }
    }
    if matching > 1 || (matching == 1 && foreign) {
        InputEvidence::Mixed
    } else if matching == 1 && complete {
        InputEvidence::Exclusive
    } else {
        InputEvidence::Unknown
    }
}

impl Client {
    /// Check the existing test thread without resuming or sending anything.
    pub async fn check_test_target(&self, thread_id: &str) -> Result<(), Error> {
        let loaded = self.call("thread/loaded/list", json!({})).await?;
        if !loaded["data"]
            .as_array()
            .ok_or(Error::Protocol)?
            .iter()
            .any(|value| value.as_str() == Some(thread_id))
        {
            return Err(Error::ThreadNotLoaded);
        }
        let read = self
            .call(
                "thread/read",
                json!({"threadId": thread_id, "includeTurns": false}),
            )
            .await?;
        if read["thread"]["id"].as_str() != Some(thread_id) {
            return Err(Error::Protocol);
        }
        if read["thread"]["status"]["type"].as_str() != Some("idle") {
            return Err(Error::ThreadNotIdle);
        }
        if !self.queue(thread_id).await?.is_empty() {
            return Err(Error::QueueNotEmpty);
        }
        Ok(())
    }

    /// Cold resume can activate queued work. The live check only attaches an
    /// already loaded, idle test thread with an empty queue.
    pub async fn attach_test_thread(&self, thread_id: &str) -> Result<AttachedThread, Error> {
        self.check_test_target(thread_id).await?;
        let response = self
            .call(
                "thread/resume",
                json!({
                    "threadId": thread_id, "excludeTurns": true,
                }),
            )
            .await?;
        if response["thread"]["id"].as_str() != Some(thread_id) {
            return Err(Error::Protocol);
        }
        if response["sandbox"]["type"].as_str() != Some("readOnly")
            || response["sandbox"]["networkAccess"].as_bool() != Some(false)
        {
            return Err(Error::TestSandboxRequired);
        }
        self.check_test_target(thread_id).await?;
        Ok(AttachedThread {
            client: self.clone(),
            id: thread_id.into(),
        })
    }

    pub async fn queue(&self, thread_id: &str) -> Result<Vec<Value>, Error> {
        self.pages("thread/queue/list", thread_id, None).await
    }

    pub async fn turns(&self, thread_id: &str) -> Result<Vec<Value>, Error> {
        self.pages("thread/turns/list", thread_id, None).await
    }

    pub async fn turn_items(&self, thread_id: &str, turn_id: &str) -> Result<Vec<Value>, Error> {
        let entries = self
            .pages("thread/items/list", thread_id, Some(turn_id))
            .await?;
        entries
            .into_iter()
            .map(|entry| {
                if entry["turnId"].as_str() != Some(turn_id) {
                    return Err(Error::Protocol);
                }
                entry.get("item").cloned().ok_or(Error::Protocol)
            })
            .collect()
    }

    async fn pages(
        &self,
        method: &'static str,
        thread_id: &str,
        turn_id: Option<&str>,
    ) -> Result<Vec<Value>, Error> {
        let mut seen = std::collections::HashSet::new();
        let mut cursor = None;
        let mut data = Vec::new();
        loop {
            let mut params = json!({"threadId": thread_id, "limit": 25});
            if let Some(turn_id) = turn_id {
                params["turnId"] = json!(turn_id);
            }
            if let Some(cursor) = cursor {
                params["cursor"] = cursor;
            }
            let page = self.call(method, params).await?;
            data.extend(
                page["data"]
                    .as_array()
                    .ok_or(Error::Protocol)?
                    .iter()
                    .cloned(),
            );
            cursor = match page.get("nextCursor") {
                None | Some(Value::Null) => return Ok(data),
                Some(next) if seen.insert(next.to_string()) => Some(next.clone()),
                Some(_) => return Err(Error::Protocol),
            };
        }
    }
}

impl AttachedThread {
    /// The broker must commit its one dispatch reservation before calling this method.
    pub async fn submit(&self, client_message_id: &str, message: &str) -> Result<String, Error> {
        let response = self
            .client
            .call(
                "thread/queue/add",
                json!({
                    "threadId": self.id,
                    "clientUserMessageId": client_message_id,
                    "input": [{"type": "text", "text": message, "text_elements": []}],
                }),
            )
            .await?;
        let queued = &response["queuedSubmission"];
        if queued["clientUserMessageId"].as_str() != Some(client_message_id) {
            return Err(Error::Protocol);
        }
        queued["id"]
            .as_str()
            .map(str::to_owned)
            .ok_or(Error::Protocol)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn input_integrity_requires_complete_same_turn_evidence() {
        let own = json!({"type": "userMessage", "clientId": "ours"});
        let manual = json!({"type": "userMessage", "clientId": null});
        assert_eq!(
            input_evidence(std::slice::from_ref(&own), "ours", false),
            InputEvidence::Unknown
        );
        assert_eq!(
            input_evidence(std::slice::from_ref(&own), "ours", true),
            InputEvidence::Exclusive
        );
        assert_eq!(
            input_evidence(&[own, manual], "ours", true),
            InputEvidence::Mixed
        );
    }

    async fn socket_pair() -> (
        WebSocketStream<tokio::io::DuplexStream>,
        WebSocketStream<tokio::io::DuplexStream>,
    ) {
        let (left, right) = tokio::io::duplex(8192);
        let (client, server) = tokio::join!(
            tokio_tungstenite::client_async("ws://localhost/", left),
            tokio_tungstenite::accept_async(right)
        );
        (client.unwrap().0, server.unwrap())
    }

    #[tokio::test]
    async fn rpc_response_is_routed_independently_of_event_consumption() {
        let (client_socket, mut server) = socket_pair().await;
        let (commands, incoming) = mpsc::channel(32);
        let (events, mut notifications) = mpsc::channel(1);
        let handle = tokio::spawn(pump(client_socket, incoming, events));
        let task = tokio::spawn(async move {
            let rpc: Value =
                serde_json::from_str(server.next().await.unwrap().unwrap().to_text().unwrap())
                    .unwrap();
            server
                .send(Message::text(
                    json!({"method": "item/started","params": {}}).to_string(),
                ))
                .await
                .unwrap();
            server
                .send(Message::text(
                    json!({"id": rpc["id"], "result": {"ok": true}}).to_string(),
                ))
                .await
                .unwrap();
            server
        });
        let value = Client(commands)
            .call("thread/queue/list", json!({}))
            .await
            .unwrap();
        assert_eq!(value["ok"], true);
        assert_eq!(
            notifications.recv().await.unwrap()["method"],
            "item/started"
        );
        drop(task.await.unwrap());
        assert!(matches!(handle.await.unwrap(), Error::Disconnected));
    }

    #[tokio::test]
    async fn target_check_stops_before_queue_on_active_thread() {
        let (commands, mut incoming) = mpsc::channel(4);
        let mock = tokio::spawn(async move {
            for (expected, response) in [
                ("thread/loaded/list", json!({"data": ["test-thread"]})),
                (
                    "thread/read",
                    json!({
                        "thread": {"id": "test-thread", "status": {"type": "active"}}
                    }),
                ),
            ] {
                let Some(Command::Call(method, _, reply)) = incoming.recv().await else {
                    panic!("missing preflight call");
                };
                assert_eq!(method, expected);
                reply.send(Ok(response)).unwrap();
            }
            assert!(incoming.recv().await.is_none());
        });
        assert!(matches!(
            Client(commands).check_test_target("test-thread").await,
            Err(Error::ThreadNotIdle)
        ));
        mock.await.unwrap();
    }

    #[tokio::test]
    async fn target_check_rejects_nonempty_queue() {
        let (commands, mut incoming) = mpsc::channel(4);
        let mock = tokio::spawn(async move {
            for (expected, response) in [
                ("thread/loaded/list", json!({"data": ["test-thread"]})),
                (
                    "thread/read",
                    json!({
                        "thread": {"id": "test-thread", "status": {"type": "idle"}}
                    }),
                ),
                (
                    "thread/queue/list",
                    json!({"data": [{"id": "existing"}], "nextCursor": null}),
                ),
            ] {
                let Some(Command::Call(method, _, reply)) = incoming.recv().await else {
                    panic!("missing preflight call");
                };
                assert_eq!(method, expected);
                reply.send(Ok(response)).unwrap();
            }
        });
        assert!(matches!(
            Client(commands).check_test_target("test-thread").await,
            Err(Error::QueueNotEmpty)
        ));
        mock.await.unwrap();
    }

    #[tokio::test]
    async fn event_overflow_ends_connection_explicitly() {
        let (client_socket, mut server) = socket_pair().await;
        let (_commands, incoming) = mpsc::channel(1);
        let (events, _notifications) = mpsc::channel(1);
        let handle = tokio::spawn(pump(client_socket, incoming, events));
        for _ in 0..2 {
            server
                .send(Message::text(json!({"method": "item/started"}).to_string()))
                .await
                .unwrap();
        }
        assert!(matches!(handle.await.unwrap(), Error::EventOverflow));
    }
}
