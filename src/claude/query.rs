//! Questions to the Claude CLI that need no model turn. Each runs in a restricted unit
//! with a fixed empty working directory and without settings, hooks, plugins or tools.
use super::{Claude, control, policy, unit::State};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{io::Read, os::unix::fs::DirBuilderExt, path::Path, time::Duration};
use tokio::time::timeout;

type Result<T> = std::result::Result<T, &'static str>;
const LIMIT: u64 = 4 * 1024 * 1024;
pub const PREFIX: &str = "helper-";

/// An open session of any kind, also an idle one or one with Remote Control.
#[derive(Deserialize, Clone, Debug)]
#[serde(rename_all = "camelCase")]
pub struct Open {
    pub session_id: Option<String>,
    pub cwd: Option<String>,
    pub status: Option<String>,
}

impl Claude {
    async fn query(&self, arguments: &[&str], input: &str, see_processes: bool) -> Result<String> {
        let _permit = self
            .queries
            .acquire()
            .await
            .map_err(|_| "claude_unavailable")?;
        let mut random = [0_u8; 8];
        getrandom::fill(&mut random).map_err(|_| "entropy_unavailable")?;
        let id = format!("{PREFIX}{:016x}", u64::from_ne_bytes(random));
        let dir = self.config.jobs.join(&id);
        let result = async {
            std::fs::DirBuilder::new()
                .mode(0o700)
                .create(&dir)
                .and_then(|()| std::fs::write(dir.join(control::MESSAGE), input))
                .map_err(|_| "control_error")?;
            let properties = policy::query_properties(self, arguments, &dir, see_processes)?;
            let name = format!("agent-bridge-claude-{id}.service");
            let finished = timeout(Duration::from_secs(20), async {
                let mut signals = self.units.watch(&name).await?;
                self.units.start(&name, properties).await?;
                while self.units.state(&name).await? == State::Busy {
                    signals.next().await?;
                }
                Ok::<_, zbus::Error>(())
            })
            .await;
            match finished {
                Ok(Ok(())) => read(&dir.join(control::OUTPUT)),
                Ok(Err(_)) => Err("manager_unavailable"),
                // The unit also limits its own runtime.
                Err(_) => Err("claude_unavailable"),
            }
        }
        .await;
        let _ = std::fs::remove_dir_all(&dir);
        result
    }

    pub async fn open_sessions(&self) -> Result<Vec<Open>> {
        // Claude checks which recorded processes are alive, so this unit must see them.
        let text = self.query(&["agents", "--json"], "", true).await?;
        serde_json::from_str(&text).map_err(|_| "session_check_failed")
    }

    pub async fn models(&self, refresh: bool) -> Result<Value> {
        let mut cache = self.models.lock().await;
        if !refresh
            && let Some((at, models)) = &*cache
            && at.elapsed() < Duration::from_secs(300)
        {
            return Ok(models.clone());
        }
        let request = json!({"type":"control_request","request_id":"models",
            "request":{"subtype":"initialize"}});
        let text = self
            .query(
                &[
                    "-p",
                    "--input-format",
                    "stream-json",
                    "--output-format",
                    "stream-json",
                    "--verbose",
                    "--strict-mcp-config",
                    "--no-session-persistence",
                    "--setting-sources",
                    "",
                    "--tools",
                    "",
                ],
                &format!("{request}\n"),
                false,
            )
            .await?;
        let models = catalog(&text).ok_or("invalid_catalog")?;
        *cache = Some((std::time::Instant::now(), models.clone()));
        Ok(models)
    }
}

fn read(path: &Path) -> Result<String> {
    let mut text = String::new();
    control::open(path)
        .and_then(|file| file.take(LIMIT).read_to_string(&mut text))
        .map_err(|_| "claude_unavailable")?;
    Ok(text)
}

fn catalog(text: &str) -> Option<Value> {
    let response = text
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .find(|v| v["type"] == "control_response")?;
    let mut out = json!({"models": []});
    for model in response["response"]["response"]["models"].as_array()? {
        let resolved = &model["resolvedModel"];
        if model["value"] == "default" {
            out["default"] = resolved.clone();
            out["default_efforts"] = model["supportedEffortLevels"].clone();
            continue;
        }
        let mut row = json!({"id": model["value"].as_str()?});
        if resolved.is_string() && *resolved != model["value"] {
            row["resolves_to"] = resolved.clone();
        }
        row["efforts"] = match &model["supportedEffortLevels"] {
            Value::Array(levels) => json!(levels),
            _ => json!([]),
        };
        out["models"].as_array_mut()?.push(row);
    }
    Some(out)
}

/// Check an explicit choice against the catalog. `None` stands for Claude's default model.
pub fn validate(catalog: &Value, model: Option<&str>, effort: Option<&str>) -> Result<()> {
    let efforts = match model {
        None => &catalog["default_efforts"],
        Some(model) => {
            let row = catalog["models"].as_array().and_then(|rows| {
                rows.iter()
                    .find(|row| row["id"] == model || row["resolves_to"] == model)
            });
            match row {
                Some(row) => &row["efforts"],
                None if catalog["default"] == model => &catalog["default_efforts"],
                None => return Err("unknown_model"),
            }
        }
    };
    match effort {
        Some(effort)
            if !efforts
                .as_array()
                .is_some_and(|list| list.iter().any(|e| e == effort)) =>
        {
            Err("unsupported_effort")
        }
        _ => Ok(()),
    }
}

#[test]
fn catalog_choices() {
    let text = format!(
        "{}\n{}\n",
        json!({"type":"system"}),
        json!({"type":"control_response","response":{"response":{"account":{"email":"x"},"models":[
            {"value":"default","resolvedModel":"big-1","supportedEffortLevels":["low","high"]},
            {"value":"big","resolvedModel":"big-1","supportedEffortLevels":["low","high"]},
            {"value":"old","resolvedModel":"old"}
        ]}}})
    );
    let c = catalog(&text).unwrap();
    assert!(!c.to_string().contains("email"));
    for (model, effort, wanted) in [
        (None, None, Ok(())),
        (None, Some("high"), Ok(())),
        (Some("big"), Some("low"), Ok(())),
        (Some("big-1"), None, Ok(())),
        (Some("big"), Some("max"), Err("unsupported_effort")),
        (Some("old"), None, Ok(())),
        (Some("old"), Some("low"), Err("unsupported_effort")),
        (Some("missing"), None, Err("unknown_model")),
    ] {
        assert_eq!(validate(&c, model, effort), wanted, "{model:?} {effort:?}");
    }
    assert!(catalog("{}").is_none());
}
