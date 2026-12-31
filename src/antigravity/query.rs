//! Helper-unit queries for Antigravity: model catalog, token expiry/refresh, session inspection,
//! and project discovery.
use super::{Antigravity, policy};
use crate::claude::{control, unit::State};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    io::Read,
    os::unix::fs::DirBuilderExt,
    path::{Path, PathBuf},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::time::timeout;

type Result<T> = std::result::Result<T, &'static str>;
const LIMIT: u64 = 4 * 1024 * 1024;
pub const PREFIX: &str = "helper-";
const EFFORT_SUFFIXES: [&str; 5] = ["xhigh", "high", "medium", "low", "max"];
/// Refresh when remaining access-token TTL falls below this threshold.
const REFRESH_THRESHOLD_SECS: u64 = 45 * 60;
/// Leave a safety margin before access-token expiry for restricted turns.
pub const TOKEN_MARGIN_SECS: u64 = 10 * 60;

#[derive(Deserialize, Clone, Debug)]
pub struct SessionInfo {
    pub id: String,
    pub title: String,
    pub cwd: Option<String>,
    pub archived: bool,
    pub db_ok: bool,
}

#[derive(Deserialize, Clone, Debug, Default)]
pub struct InspectReport {
    pub sessions: Vec<SessionInfo>,
    pub busy: BTreeSet<String>,
    pub locked: BTreeSet<String>,
}

impl Antigravity {
    async fn run_helper(
        &self,
        build: impl FnOnce(&Antigravity, &Path) -> Result<crate::claude::unit::Properties>,
    ) -> Result<String> {
        let _permit = self
            .queries
            .acquire()
            .await
            .map_err(|_| "antigravity_unavailable")?;
        let mut random = [0_u8; 8];
        getrandom::fill(&mut random).map_err(|_| "entropy_unavailable")?;
        let id = format!("{PREFIX}{:016x}", u64::from_ne_bytes(random));
        let dir = self.config.jobs.join(&id);
        let result = async {
            std::fs::DirBuilder::new()
                .mode(0o700)
                .create(&dir)
                .and_then(|()| std::fs::write(dir.join(control::MESSAGE), ""))
                .map_err(|_| "control_error")?;
            let props = build(self, &dir)?;
            let name = format!("agent-bridge-antigravity-{id}.service");
            let finished = timeout(Duration::from_secs(20), async {
                let mut signals = self.units.watch(&name).await?;
                self.units.start(&name, props).await?;
                while self.units.state(&name).await? == State::Busy {
                    signals.next().await?;
                }
                Ok::<_, zbus::Error>(())
            })
            .await;
            match finished {
                Ok(Ok(())) => read_output(&dir.join(control::OUTPUT)),
                Ok(Err(_)) => Err("manager_unavailable"),
                Err(_) => Err("antigravity_unavailable"),
            }
        }
        .await;
        let _ = std::fs::remove_dir_all(&dir);
        result
    }

    pub async fn models(&self, refresh: bool) -> Result<Value> {
        let mut cache = self.models.lock().await;
        if !refresh
            && let Some((at, models)) = &*cache
            && at.elapsed() < Duration::from_secs(300)
        {
            return Ok(models.clone());
        }
        let text = self.run_helper(policy::models_properties).await?;
        let catalog = parse_models(&text).ok_or("invalid_catalog")?;
        *cache = Some((std::time::Instant::now(), catalog.clone()));
        Ok(catalog)
    }

    pub async fn inspect(&self) -> Result<InspectReport> {
        let text = self.run_helper(policy::inspect_properties).await?;
        serde_json::from_str(&text).map_err(|_| "session_check_failed")
    }

    pub async fn token_expiry(&self) -> Result<u64> {
        let text = self.run_helper(policy::expiry_properties).await?;
        text.trim().parse::<u64>().map_err(|_| "login_unavailable")
    }

    /// Ensure the access token has enough remaining TTL for a restricted turn.
    /// Refreshes are serialized behind `self.refresh_lock` across all parallel launches.
    pub async fn ensure_fresh_token(&self) -> Result<u64> {
        let expiry = self.token_expiry().await?;
        let now = now_secs();
        if expiry.saturating_sub(now) >= REFRESH_THRESHOLD_SECS {
            return Ok(expiry);
        }
        let _guard = self.refresh_lock.lock().await;
        let expiry = self.token_expiry().await?;
        let now = now_secs();
        if expiry.saturating_sub(now) >= REFRESH_THRESHOLD_SECS {
            return Ok(expiry);
        }
        let _ = self.run_helper(policy::refresh_properties).await;
        self.token_expiry().await
    }
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

fn read_output(path: &Path) -> Result<String> {
    let mut text = String::new();
    control::open(path)
        .and_then(|file| file.take(LIMIT).read_to_string(&mut text))
        .map_err(|_| "antigravity_unavailable")?;
    Ok(text)
}

/// Encode a single user prompt as one NDJSON line, escaping U+2028/U+2029 so no message
/// can ever split into multiple stream-json turns.
pub fn encode_message(message: &str) -> Result<String> {
    let mut line = serde_json::to_string(&json!({"event":"user","message":{"content":message}}))
        .map_err(|_| "invalid_request")?;
    if line.contains('\u{2028}') || line.contains('\u{2029}') {
        line = line
            .replace('\u{2028}', "\\u2028")
            .replace('\u{2029}', "\\u2029");
    }
    line.push('\n');
    Ok(line)
}

/// Parse TSV output of `agy models` into grouped `{ id, default_effort, efforts }` rows.
/// Non-suffixed entries (such as Orchestrator) expose `efforts: []`.
pub fn parse_models(text: &str) -> Option<Value> {
    let mut order: Vec<String> = Vec::new();
    let mut groups: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let slug = line.split('\t').next()?.trim();
        if slug.is_empty() || slug.contains(' ') {
            continue;
        }
        let (base, effort) = split_effort(slug);
        if !groups.contains_key(base) {
            order.push(base.to_owned());
        }
        let list = groups.entry(base.to_owned()).or_default();
        if let Some(effort) = effort
            && !list.iter().any(|e| e == effort)
        {
            list.push(effort.to_owned());
        }
    }
    if order.is_empty() {
        return None;
    }
    let default = order.first().cloned().unwrap_or_default();
    let models: Vec<Value> = order
        .into_iter()
        .map(|id| {
            let efforts = groups.remove(&id).unwrap_or_default();
            if efforts.is_empty() {
                json!({"id": id, "efforts": []})
            } else {
                let default_effort = efforts[0].clone();
                json!({"id": id, "default_effort": default_effort, "efforts": efforts})
            }
        })
        .collect();
    Some(json!({"default": default, "models": models}))
}

fn split_effort(slug: &str) -> (&str, Option<&str>) {
    for suffix in EFFORT_SUFFIXES {
        if let Some(base) = slug.strip_suffix(&format!("-{suffix}"))
            && !base.is_empty()
        {
            return (base, Some(suffix));
        }
    }
    (slug, None)
}

/// Validate a caller's `(model, effort)` selection against the live catalog.
/// Accepts either a base model + effort OR an exact effort-suffixed slug.
pub fn validate(catalog: &Value, model: Option<&str>, effort: Option<&str>) -> Result<()> {
    let models = catalog["models"].as_array().ok_or("invalid_catalog")?;
    let Some(model) = model else {
        if let Some(effort) = effort {
            let default = catalog["default"].as_str().ok_or("invalid_catalog")?;
            let row = models
                .iter()
                .find(|r| r["id"] == default)
                .ok_or("unknown_model")?;
            if !row["efforts"]
                .as_array()
                .is_some_and(|list| list.iter().any(|e| e == effort))
            {
                return Err("unsupported_effort");
            }
        }
        return Ok(());
    };
    if let Some(row) = models.iter().find(|r| r["id"] == model) {
        if let Some(effort) = effort
            && !row["efforts"]
                .as_array()
                .is_some_and(|list| list.iter().any(|e| e == effort))
        {
            return Err("unsupported_effort");
        }
        return Ok(());
    }
    // Also accept exact effort-suffixed slugs (e.g. `gemini-4-hydrogen-low`).
    let (base, suffix) = split_effort(model);
    if let Some(suffix) = suffix
        && let Some(row) = models.iter().find(|r| r["id"] == base)
        && row["efforts"]
            .as_array()
            .is_some_and(|list| list.iter().any(|e| e == suffix))
    {
        if effort.is_some_and(|e| e != suffix) {
            return Err("unsupported_effort");
        }
        return Ok(());
    }
    Err("unknown_model")
}

/// Reconcile Antigravity's `~/.gemini/config/projects/*.json` entries with valid local paths.
/// Entries with empty `projectResources` (such as placeholder projects) are ignored.
pub fn config_projects(home: &Path) -> BTreeSet<PathBuf> {
    let mut out = BTreeSet::new();
    let Ok(entries) = std::fs::read_dir(home.join(".gemini/config/projects")) else {
        return out;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.extension().and_then(|e| e.to_str()) != Some("json") {
            continue;
        }
        let Ok(raw) = std::fs::read(&path) else {
            continue;
        };
        let Ok(v) = serde_json::from_slice::<Value>(&raw) else {
            continue;
        };
        if let Some(resources) = v["projectResources"]["resources"].as_array() {
            for res in resources {
                if let Some(uri) = res["gitFolder"]["folderUri"].as_str()
                    && let Some(local) = uri.strip_prefix("file://")
                {
                    let p = PathBuf::from(local);
                    if p.to_str().is_some_and(crate::catalog::safe) {
                        out.insert(p);
                    }
                }
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn groups_effort_variants_and_validates_both_forms() {
        let tsv = "\
gemini-4-neon-high\tGemini Neon (High)
gemini-4-neon-xhigh\tGemini Neon (XHigh)
gemini-4-neon-low\tGemini Neon (Low)
gemini-pro-orchestrator-neon\tOrchestrator (Neon)
";
        let cat = parse_models(tsv).unwrap();
        assert_eq!(cat["default"], "gemini-4-neon");
        assert_eq!(cat["models"][0]["default_effort"], "high");
        assert_eq!(cat["models"][0]["efforts"], json!(["high", "xhigh", "low"]));
        assert_eq!(cat["models"][1]["efforts"], json!([]));

        assert_eq!(validate(&cat, None, Some("high")), Ok(()));
        assert_eq!(
            validate(&cat, None, Some("medium")),
            Err("unsupported_effort")
        );
        assert_eq!(validate(&cat, Some("gemini-4-neon"), Some("low")), Ok(()));
        assert_eq!(validate(&cat, Some("gemini-4-neon-low"), None), Ok(()));
        assert_eq!(
            validate(&cat, Some("gemini-4-neon-low"), Some("high")),
            Err("unsupported_effort")
        );
        assert_eq!(
            validate(&cat, Some("gemini-pro-orchestrator-neon"), None),
            Ok(())
        );
        assert_eq!(validate(&cat, Some("bogus"), None), Err("unknown_model"));
    }

    #[test]
    fn encodes_message_escaping_unicode_line_separators() {
        let line = encode_message("/model\r\nA\u{2028}B\u{2029}C").unwrap();
        assert!(line.ends_with('\n'));
        assert_eq!(line.matches('\n').count(), 1);
        assert!(!line.contains('\u{2028}'));
        assert!(!line.contains('\u{2029}'));
    }
}
