//! Claude Code. One transient systemd user unit runs one turn.
pub mod control;
pub(crate) mod output;
pub(crate) mod policy;
pub(crate) mod query;
pub(crate) mod sessions;
pub(crate) mod unit;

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
    /// Seconds.
    #[serde(default = "runtime_max")]
    pub runtime_max: u64,
    /// Optional workspace paths within the configured roots.
    #[serde(default)]
    pub workspace_roots: Vec<PathBuf>,
}

fn max_parallel() -> usize {
    4
}
fn runtime_max() -> u64 {
    6 * 60 * 60
}

pub(crate) struct Claude {
    pub config: Config,
    pub units: unit::Units,
    /// Resolved path of this binary, so an update cannot replace the helpers of a running turn.
    pub helper: PathBuf,
    pub home: PathBuf,
    /// Broker state that restricted turns must not see.
    pub hidden: Vec<PathBuf>,
    /// Helper units at the same time.
    queries: Semaphore,
    models: Mutex<Option<(Instant, Value)>>,
}

impl Claude {
    pub fn new(config: Config, uid: u32, hidden: Vec<PathBuf>) -> std::io::Result<Self> {
        Ok(Self {
            config,
            units: unit::Units::new(uid),
            helper: std::env::current_exe()?.canonicalize()?,
            home: std::env::home_dir()
                .ok_or_else(|| std::io::Error::other("unknown home directory"))?
                .canonicalize()?,
            hidden,
            queries: Semaphore::new(2),
            models: Mutex::new(None),
        })
    }

    pub fn transcripts(&self) -> PathBuf {
        self.home.join(".claude/projects")
    }
}
