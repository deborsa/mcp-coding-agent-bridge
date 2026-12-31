//! Google Antigravity CLI (`agy`). One transient systemd user unit runs one turn.
pub mod launch;
pub(crate) mod output;
pub(crate) mod policy;
pub(crate) mod query;

use crate::claude::unit::Units;
use serde::Deserialize;
use serde_json::Value;
use std::{path::PathBuf, time::Instant};
use tokio::sync::{Mutex, Semaphore};

#[derive(Deserialize, Clone, Debug)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub binary: PathBuf,
    /// Control directory of the turns. Must not be reachable for restricted turns.
    pub jobs: PathBuf,
    /// False stops new jobs. Accepted ones are still observed and readable.
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "max_parallel")]
    pub max_parallel: usize,
    /// Maximum seconds per turn (restricted turns are additionally capped by access-token TTL).
    #[serde(default = "runtime_max")]
    pub runtime_max: u64,
    /// Optional workspace paths within the configured roots.
    #[serde(default)]
    pub workspace_roots: Vec<PathBuf>,
    /// Required so bridge billing policy never silently diverges from the host TUI.
    pub use_g1_credits: bool,
}

fn max_parallel() -> usize {
    4
}
fn runtime_max() -> u64 {
    6 * 60 * 60
}

pub(crate) struct Antigravity {
    pub config: Config,
    pub units: Units,
    /// Resolved path of this binary, so an update cannot replace helpers of a running turn.
    pub helper: PathBuf,
    pub home: PathBuf,
    /// Broker state that restricted turns must not see.
    pub hidden: Vec<PathBuf>,
    /// Helper units running at the same time.
    pub queries: Semaphore,
    /// Serializes pre-launch OAuth token refreshes across all parallel launches.
    pub refresh_lock: Mutex<()>,
    pub models: Mutex<Option<(Instant, Value)>>,
}

impl Antigravity {
    pub fn new(config: Config, uid: u32, hidden: Vec<PathBuf>) -> std::io::Result<Self> {
        Ok(Self {
            config,
            units: Units::new(uid),
            helper: std::env::current_exe()?.canonicalize()?,
            home: std::env::home_dir()
                .ok_or_else(|| std::io::Error::other("unknown home directory"))?
                .canonicalize()?,
            hidden,
            queries: Semaphore::new(2),
            refresh_lock: Mutex::new(()),
            models: Mutex::new(None),
        })
    }
}
