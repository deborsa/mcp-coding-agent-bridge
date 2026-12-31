//! Transient units of the systemd user manager, controlled over its private bus.
use futures_util::StreamExt;
use rustix::fs::inotify;
use std::{collections::HashMap, io, num::NonZero, os::fd::OwnedFd, path::Path, time::Duration};
use tokio::{io::unix::AsyncFd, sync::Mutex, time::timeout};
use zbus::{
    Connection, MatchRule, MessageStream, ObjectPath, OwnedObjectPath, OwnedVariant, Structure,
    Variant, message,
};

const SYSTEMD: &str = "org.freedesktop.systemd1";
const MANAGER: &str = "org.freedesktop.systemd1.Manager";
const UNIT: &str = "org.freedesktop.systemd1.Unit";
const ROOT: &str = "/org/freedesktop/systemd1";
const CALL_TIMEOUT: Duration = Duration::from_secs(20);

type Result<T> = std::result::Result<T, zbus::Error>;
/// Path, arguments including the program name, and systemd's command flags.
pub type Command = (String, Vec<String>, Vec<String>);
pub type Properties = Vec<(&'static str, Variant<'static>)>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum State {
    /// Not loaded, so nothing of it runs.
    Gone,
    /// Starting, running or stopping, or a start is still queued.
    Busy,
    /// Loaded, but inactive or failed after all stop commands.
    Ended,
}

pub fn name_for(prefix: &str, id: &str) -> String {
    format!("{prefix}-{id}.service")
}

pub fn name(id: &str) -> String {
    name_for("agent-bridge-claude", id)
}

/// Object path of a unit in systemd's escaping. The names only contain ASCII.
fn path(name: &str) -> String {
    let mut path = format!("{ROOT}/unit/");
    for (index, byte) in name.bytes().enumerate() {
        if byte.is_ascii_alphabetic() || (byte.is_ascii_digit() && index > 0) {
            path.push(byte.into());
        } else {
            path.push_str(&format!("_{byte:02x}"));
        }
    }
    path
}

pub struct Units {
    address: String,
    connection: Mutex<Option<Connection>>,
}

impl Units {
    pub fn new(uid: u32) -> Self {
        Self {
            address: format!("unix:path=/run/user/{uid}/bus"),
            connection: Mutex::new(None),
        }
    }

    async fn connection(&self) -> Result<Connection> {
        let mut slot = self.connection.lock().await;
        if let Some(connection) = &*slot {
            return Ok(connection.clone());
        }
        let connection = bounded(async {
            let connection = zbus::connection::Builder::address(self.address.as_str())
                .build()
                .await?;
            connection
                .call_method(Some(SYSTEMD), ROOT, Some(MANAGER), "Subscribe", &())
                .await?;
            Ok(connection)
        })
        .await?;
        *slot = Some(connection.clone());
        Ok(connection)
    }

    /// Forget a connection after a transport error. The next call opens a new one.
    async fn check<T>(&self, result: Result<T>) -> Result<T> {
        if let Err(error) = &result
            && !matches!(error, zbus::Error::MethodError(..))
        {
            *self.connection.lock().await = None;
        }
        result
    }

    pub async fn start(&self, name: &str, properties: Properties) -> Result<()> {
        let connection = self.connection().await?;
        let auxiliary: Vec<(&str, Vec<(&str, Variant<'_>)>)> = Vec::new();
        let result = bounded(connection.call_method(
            Some(SYSTEMD),
            ROOT,
            Some(MANAGER),
            "StartTransientUnit",
            &(name, "fail", properties, auxiliary),
        ))
        .await;
        self.check(result.map(drop)).await
    }

    pub async fn stop(&self, name: &str) -> Result<()> {
        let connection = self.connection().await?;
        let result = bounded(connection.call_method(
            Some(SYSTEMD),
            ROOT,
            Some(MANAGER),
            "StopUnit",
            &(name, "replace"),
        ))
        .await;
        match self.check(result.map(drop)).await {
            Err(error) if no_such_unit(&error) => Ok(()),
            other => other,
        }
    }

    pub async fn state(&self, name: &str) -> Result<State> {
        let connection = self.connection().await?;
        let result = bounded(async {
            let path: OwnedObjectPath = connection
                .call_method(Some(SYSTEMD), ROOT, Some(MANAGER), "GetUnit", &(name))
                .await?
                .body()
                .deserialize()?;
            let properties: HashMap<String, OwnedVariant> = connection
                .call_method(
                    Some(SYSTEMD),
                    path.as_str(),
                    Some("org.freedesktop.DBus.Properties"),
                    "GetAll",
                    &(UNIT),
                )
                .await?
                .body()
                .deserialize()?;
            let active: &str = properties
                .get("ActiveState")
                .ok_or(zbus::Error::InvalidReply)?
                .downcast_ref()?;
            let (job, _): (u32, ObjectPath<'_>) = properties
                .get("Job")
                .ok_or(zbus::Error::InvalidReply)?
                .downcast_ref::<Structure<'_>>()?
                .try_into()?;
            Ok(match active {
                "inactive" | "failed" if job == 0 => State::Ended,
                _ => State::Busy,
            })
        })
        .await;
        match self.check(result).await {
            Err(error) if no_such_unit(&error) => Ok(State::Gone),
            other => other,
        }
    }

    /// Watch first and inspect afterwards, so no change is lost in between.
    pub async fn watch(&self, name: &str) -> Result<Watch> {
        let connection = self.connection().await?;
        let path = path(name);
        let result = bounded(async {
            let signal = || {
                MatchRule::builder()
                    .msg_type(message::Type::Signal)
                    .sender(SYSTEMD)
            };
            let changed = signal()
                .interface("org.freedesktop.DBus.Properties")
                .member("PropertiesChanged")
                .path(path.as_str())
                .build()?;
            let removed = signal()
                .interface(MANAGER)
                .member("UnitRemoved")
                .arg(0, name)
                .build()?;
            Ok(Watch {
                changed: MessageStream::for_match_rule(changed, &connection, NonZero::new(64))
                    .await?,
                removed: MessageStream::for_match_rule(removed, &connection, NonZero::new(8))
                    .await?,
            })
        })
        .await;
        self.check(result).await
    }
}

pub struct Watch {
    changed: MessageStream,
    removed: MessageStream,
}

impl Watch {
    /// Wait for any state change. An error means that the bus connection ended.
    pub async fn next(&mut self) -> Result<()> {
        let message = tokio::select! {
            m = self.changed.next() => m,
            m = self.removed.next() => m,
        };
        message
            .ok_or_else(|| zbus::Error::from(io::Error::from(io::ErrorKind::ConnectionReset)))?
            .map(drop)
    }
}

async fn bounded<T>(work: impl Future<Output = Result<T>>) -> Result<T> {
    timeout(CALL_TIMEOUT, work)
        .await
        .map_err(|_| io::Error::from(io::ErrorKind::TimedOut))?
}

fn no_such_unit(error: &zbus::Error) -> bool {
    matches!(error, zbus::Error::MethodError(name, ..)
        if name.as_str() == "org.freedesktop.systemd1.NoSuchUnit")
}

/// Wakes the reader when the turn appends output.
pub struct FileWatch(AsyncFd<OwnedFd>);

impl FileWatch {
    pub fn new(path: &Path) -> io::Result<Self> {
        let fd = inotify::init(inotify::CreateFlags::NONBLOCK | inotify::CreateFlags::CLOEXEC)?;
        inotify::add_watch(&fd, path, inotify::WatchFlags::MODIFY)?;
        // SAFETY: `OwnedFd` keeps this descriptor open and unchanged until it is dropped,
        // and `AsyncFd` owns it and never hands it out.
        Ok(Self(unsafe { AsyncFd::register(fd) }?))
    }

    pub async fn next(&self) -> io::Result<()> {
        loop {
            let mut ready = self.0.readable().await?;
            let mut buffer = [0_u8; 4096];
            match ready.try_io(|fd| Ok(rustix::io::read(fd, &mut buffer)?)) {
                Ok(result) => return result.map(drop),
                Err(_would_block) => {}
            }
        }
    }
}

#[test]
fn unit_paths_use_systemd_escaping() {
    assert_eq!(
        path("agent-bridge-claude-0a.service"),
        "/org/freedesktop/systemd1/unit/agent_2dbridge_2dclaude_2d0a_2eservice"
    );
}
