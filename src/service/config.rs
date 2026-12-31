//! Shared broker configuration, policy validation and local diagnostics.
use super::Failure;
use serde::Deserialize;
use std::{io, path::PathBuf};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub gateway_uid: u32,
    pub projects_root: String,
    pub standalone_root: String,
    pub agent_uid: u32,
    pub owner: String,
    #[serde(default)]
    pub trusted_owner_full_access: bool,
    /// Release provisional assistant text before the final integrity check.
    #[serde(default)]
    pub progress_text: bool,
    /// Allow long synchronous waits for callers that accept progress frames.
    #[serde(default)]
    pub long_wait: bool,
    #[serde(default)]
    pub legacy_fingerprints: Option<crate::idempotency::Legacy>,
    pub database: PathBuf,
    #[serde(default)]
    pub providers: Providers,
}
#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Providers {
    pub codex: Option<CodexConfig>,
    #[serde(default)]
    pub claude: Option<crate::claude::Config>,
    #[serde(default)]
    pub antigravity: Option<crate::antigravity::Config>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CodexConfig {
    #[serde(default)]
    pub enabled: bool,
    pub binary: PathBuf,
    pub socket_directory: PathBuf,
}
impl Config {
    pub(super) fn codex(&self) -> Result<&CodexConfig, Failure> {
        self.providers
            .codex
            .as_ref()
            .filter(|x| x.enabled)
            .ok_or("agent_unavailable")
    }

    pub(super) fn active(&self) -> bool {
        self.codex().is_ok()
            || self.providers.claude.as_ref().is_some_and(|c| c.enabled)
            || self
                .providers
                .antigravity
                .as_ref()
                .is_some_and(|a| a.enabled)
    }
    pub(super) fn validate(&self) -> io::Result<()> {
        use std::path::{Component, Path};
        let bad = || io::Error::other("invalid identity, provider settings or unsafe paths");
        let valid = |p: &Path| {
            p.is_absolute()
                && p.parent().is_some()
                && !p.components().any(|c| matches!(c, Component::ParentDir))
        };
        let overlap = |a: &Path, b: &Path| a.starts_with(b) || b.starts_with(a);
        let a = Path::new(&self.projects_root);
        let b = Path::new(&self.standalone_root);
        let db = self.database.parent().ok_or_else(bad)?;
        if self.owner.trim().is_empty()
            || self.agent_uid == 0
            || self.gateway_uid == 0
            || self.gateway_uid == self.agent_uid
            || !valid(&self.database)
            || !valid(db)
            || !valid(a)
            || !valid(b)
            || overlap(a, b)
            || overlap(a, db)
            || overlap(b, db)
        {
            return Err(bad());
        }
        if let Ok(c) = self.codex()
            && (!valid(&c.binary)
                || !valid(&c.socket_directory)
                || overlap(a, &c.socket_directory)
                || overlap(b, &c.socket_directory))
        {
            return Err(bad());
        }
        let mut jobs: Vec<&std::path::Path> = Vec::new();
        for (bin, dir, roots, parallel, limit) in [
            self.providers
                .claude
                .as_ref()
                .filter(|c| c.enabled)
                .map(|c| {
                    (
                        &c.binary,
                        &c.jobs,
                        &c.workspace_roots,
                        c.max_parallel,
                        c.runtime_max,
                    )
                }),
            self.providers
                .antigravity
                .as_ref()
                .filter(|c| c.enabled)
                .map(|c| {
                    (
                        &c.binary,
                        &c.jobs,
                        &c.workspace_roots,
                        c.max_parallel,
                        c.runtime_max,
                    )
                }),
        ]
        .into_iter()
        .flatten()
        {
            if !valid(bin)
                || !valid(dir)
                || self.database.starts_with(dir)
                || dir.starts_with(&self.database)
                || parallel == 0
                || limit == 0
                || overlap(a, dir)
                || overlap(b, dir)
                || jobs.iter().any(|j| overlap(j, dir))
                || roots
                    .iter()
                    .any(|r| !valid(r) || !(r.starts_with(a) || r.starts_with(b)))
            {
                return Err(bad());
            }
            jobs.push(dir.as_path());
        }
        Ok(())
    }
}
pub fn diagnose(path: &str, doctor: bool) -> io::Result<()> {
    let c: Config = serde_json::from_slice(&std::fs::read(path)?)?;
    c.validate()?;
    if !c.active() {
        println!("No provider enabled. Enable one before starting the broker.");
    }
    if !doctor {
        println!("Configuration valid");
        return Ok(());
    }
    use std::os::unix::fs::{FileTypeExt, MetadataExt};
    let executable = |p: &std::path::Path| {
        p.metadata()
            .is_ok_and(|m| m.is_file() && m.mode() & 0o111 != 0 && m.mode() & 0o022 == 0)
    };
    let private = |p: &std::path::Path| {
        p.symlink_metadata()
            .is_ok_and(|m| m.is_dir() && m.uid() == c.agent_uid && m.mode() & 0o077 == 0)
    };
    let mut ok = true;
    let mut check = |label: &str, valid: bool| {
        println!(
            "{}: {}",
            label,
            if valid {
                "OK"
            } else {
                "check installation or permissions"
            }
        );
        ok &= valid;
    };
    check(
        "Run doctor as the configured runner",
        rustix::process::getuid().as_raw() == c.agent_uid,
    );
    check(
        "Private database directory (runner-owned, mode 0700)",
        c.database.parent().is_some_and(private),
    );
    for root in [&c.projects_root, &c.standalone_root] {
        let p = std::path::Path::new(root);
        check(
            "Canonical workspace",
            p.is_dir() && p.canonicalize().is_ok_and(|r| r == p),
        );
    }
    if let Ok(x) = c.codex() {
        check(
            "Codex binary and managed directory",
            executable(&x.binary) && private(&x.socket_directory),
        );
    }
    let mut units = false;
    if let Some(x) = c.providers.claude.filter(|x| x.enabled) {
        units = true;
        check(
            "Claude binary and jobs",
            executable(&x.binary) && private(&x.jobs),
        )
    }
    if let Some(x) = c.providers.antigravity.filter(|x| x.enabled) {
        units = true;
        check(
            "Antigravity binary and jobs",
            executable(&x.binary) && private(&x.jobs),
        )
    }
    if units {
        let version = std::process::Command::new("/usr/bin/systemctl")
            .arg("--version")
            .output()
            .ok()
            .and_then(|o| {
                String::from_utf8_lossy(&o.stdout)
                    .split_whitespace()
                    .nth(1)?
                    .parse::<u32>()
                    .ok()
            });
        check(
            "systemd 257+ for PrivatePIDs",
            version.is_some_and(|v| v >= 257),
        );
        check(
            "User manager bus",
            std::path::Path::new(&format!("/run/user/{}/bus", c.agent_uid))
                .metadata()
                .is_ok_and(|m| m.file_type().is_socket()),
        );
        check(
            "Bubblewrap",
            std::path::Path::new("/usr/bin/bwrap").is_file(),
        );
    }
    println!("Login, sandbox capabilities and live connectivity require separate verification.");
    if ok {
        Ok(())
    } else {
        Err(io::Error::other("preflight failed"))
    }
}
