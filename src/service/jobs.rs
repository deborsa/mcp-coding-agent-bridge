use super::*;
use rusqlite::OptionalExtension;
use serde::{Deserialize, Serialize};
#[derive(Serialize, Deserialize)]
pub(super) struct Options {
    pub agent: String,
    pub thread_id: Option<String>,
    pub project: Option<String>,
    pub model: Option<String>,
    // Preserve serialized V2.2 idempotency keys when effort is omitted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort: Option<String>,
    pub permissions: Option<Permissions>,
}
impl Broker {
    pub(super) async fn save(&self, r: &Receipt) -> Result<(), Failure> {
        let r = r.clone();
        self.worker
            .call(move |s| {
                if s.0.execute(
                    "UPDATE requests SET receipt=? WHERE request_id=? AND owner_id=?",
                    rusqlite::params![serde_json::to_string(&r)?, r.request_id, r.owner_id],
                )? != 1
                {
                    return Err(crate::storage::Error::StaleVersion);
                }
                Ok(())
            })
            .await
            .map_err(|_| "storage_error")
    }
    pub(super) async fn models(&self, c: &Client, refresh: bool) -> Result<Value, Failure> {
        let mut cache = self.model_cache.lock().await;
        if !refresh
            && let Some((at, v)) = &*cache
            && now() < at + 300
        {
            return Ok(v.clone());
        }
        let v = cat::models(c).await?;
        *cache = Some((now(), v.clone()));
        Ok(v)
    }
    pub(super) async fn accept(&self, a: SubmitArgs) -> Result<Receipt, Failure> {
        let key = a.idempotency_key;
        if key.is_empty()
            || key.len() > 128
            || key.trim() != key
            || a.message.trim().is_empty()
            || a.message.len() > 32768
        {
            return Err("invalid_request");
        }
        let opts = Options {
            agent: match a.agent {
                AgentKind::Codex => "codex",
                AgentKind::Claude => "claude",
                AgentKind::Antigravity => "antigravity",
            }
            .into(),
            thread_id: a.thread_id,
            project: a.project,
            model: a.model,
            effort: a.effort,
            permissions: a.permissions,
        };
        let alias = serde_json::to_string(&opts).map_err(|_| "invalid_request")?;
        let owner = self.cfg.owner.clone();
        let legacy = self.cfg.legacy_fingerprints.clone();
        let agent = a.agent;
        let available = match agent {
            AgentKind::Codex => self.cfg.codex().is_ok(),
            AgentKind::Claude => self.claude.as_ref().is_some_and(|c| c.config.enabled),
            AgentKind::Antigravity => self.antigravity.as_ref().is_some_and(|a| a.config.enabled),
        };
        self.worker
            .try_call(move |s| {
                s.expire_contents(now())?;
                let input = Submission {
                    alias: &alias,
                    message: &a.message,
                    conversation_handle: None,
                    parent_request_id: None,
                };
                let existing = s.receipt(&owner, &key)?;
                if let Some(old) = existing.as_ref().filter(|r| r.scheme != 3) {
                    let Some(cfg) = legacy else {
                        return Ok(Err("legacy_receipt_unverifiable"));
                    };
                    if old.owner_id != owner
                        || old.idempotency_key != key
                        || old.target.provider != agent.provider()
                    {
                        return Ok(Err("idempotency_conflict"));
                    }
                    // Frozen v2 wire order. Do not extend with new submission fields.
                    #[derive(Serialize)]
                    struct Historic<'a> {
                        agent: &'a str,
                        thread_id: &'a Option<String>,
                        project: &'a Option<String>,
                        model: &'a Option<String>,
                        #[serde(skip_serializing_if = "Option::is_none")]
                        effort: Option<&'a str>,
                        permissions: &'a Option<Permissions>,
                    }
                    let alias = serde_json::to_string(&Historic {
                        agent: if agent == AgentKind::Codex {
                            &cfg.codex_agent_alias
                        } else {
                            &opts.agent
                        },
                        thread_id: &opts.thread_id,
                        project: &opts.project,
                        model: &opts.model,
                        effort: opts.effort.as_deref(),
                        permissions: &opts.permissions,
                    })?;
                    return Ok(
                        if old.matches_legacy(
                            &Submission {
                                alias: &alias,
                                ..input
                            },
                            &cfg,
                        ) {
                            Ok(old.clone())
                        } else {
                            Err("idempotency_conflict")
                        },
                    );
                }
                match replay(existing.as_ref(), &owner, &key, &input) {
                    Replay::Existing(_) => return Ok(existing.ok_or("storage_error")),
                    Replay::Conflict => return Ok(Err("idempotency_conflict")),
                    Replay::New => {}
                }
                if !available {
                    return Ok(Err("agent_unavailable"));
                }
                let unit_agent = matches!(agent, AgentKind::Claude | AgentKind::Antigravity);
                if opts.thread_id.as_deref().is_some_and(|t| {
                    // One spelling per session ID, or its queue would split.
                    !crate::live_check::uuid_shape(t)
                        || (unit_agent && t.bytes().any(|b| b.is_ascii_uppercase()))
                }) {
                    return Ok(Err("invalid_thread"));
                }
                if opts
                    .project
                    .as_deref()
                    .is_some_and(|p| opts.thread_id.is_some() || !cat::valid_name(p))
                {
                    return Ok(Err("invalid_project"));
                }
                let Ok(id) = handle() else {
                    return Ok(Err("entropy_unavailable"));
                };
                let new_session = unit_agent && opts.thread_id.is_none();
                let created_by_bridge = agent == AgentKind::Antigravity && opts.thread_id.is_none();
                let thread_id = match opts.thread_id {
                    Some(id) => id,
                    None if agent == AgentKind::Claude => session_id(&id),
                    None => format!("new-{id}"),
                };
                let target = TargetIdentity {
                    provider: a.agent.provider().into(),
                    host: "local".into(),
                    thread_id,
                    requested_alias: alias.clone(),
                };
                let mut r = Receipt::new(owner, key, id, target, &input);
                r.job = Some(Job {
                    new_session,
                    created_by_bridge,
                    ..Job::default()
                });
                Ok(match s.accept(&r, &input, Request::accepted(now(), 1))? {
                    Acceptance::Inserted => Ok(r),
                    Acceptance::QuotaExceeded => Err("quota_exceeded"),
                    Acceptance::TargetBlocked => Err("target_blocked"),
                    _ => Err("idempotency_conflict"),
                })
            })
            .await
            .map_err(|_| "storage_busy")?
    }
    pub(super) async fn generation(&self, t: &TargetIdentity) -> Result<Option<u64>, Failure> {
        let args = (
            self.cfg.owner.clone(),
            t.provider.clone(),
            t.thread_id.clone(),
            self.cfg.trusted_owner_full_access,
        );
        self.worker
            .call(move |s| {
                Ok(s.0.query_row(
            "SELECT generation FROM thread_grants WHERE owner=? AND provider=? AND thread=? AND revoked IS NULL
             AND (automatic=0 OR ?)",args,|r|r.get(0)).optional()?)
            })
            .await
            .map_err(|_| "storage_error")
    }

    // The authenticated gateway represents exactly one configured owner. A revoked
    // row remains a tombstone. Only a local decision may reactivate it.
    pub(super) async fn grant(&self, r: &mut Receipt, automatic: bool) -> Result<(), Failure> {
        if r.owner_id != self.cfg.owner || (automatic && !self.cfg.trusted_owner_full_access) {
            return Err("approval_required");
        }
        let args = (
            r.owner_id.clone(),
            r.target.provider.clone(),
            r.target.thread_id.clone(),
            now(),
            automatic,
        );
        let generation = self
            .worker
            .call(move |s| {
                Ok(s.0.query_row(
            "INSERT INTO thread_grants(owner,provider,thread,generation,approved,revoked,automatic)
             VALUES(?,?,?,1,?,NULL,?)
             ON CONFLICT(owner,provider,thread) DO UPDATE SET
             generation=generation+1,approved=excluded.approved,revoked=NULL,automatic=0
             WHERE excluded.automatic=0 AND (revoked IS NOT NULL OR thread_grants.automatic=1)
             RETURNING generation",args,|row|row.get::<_,u64>(0)).optional()?)
            })
            .await
            .map_err(|_| "storage_error")?;
        let generation = match generation {
            Some(g) => g,
            None => self.generation(&r.target).await?.ok_or("revoked")?,
        };
        let job = r.job.as_mut().ok_or("legacy_target")?;
        job.generation = Some(generation);
        job.approved = false;
        job.confirmation_until = None;
        self.save(r).await
    }

    pub(super) async fn full_access(&self, r: &mut Receipt, new: bool) -> Result<(), Failure> {
        if r.owner_id != self.cfg.owner {
            return Err("owner_mismatch");
        }
        let current = self.generation(&r.target).await?;
        let job = r.job.as_mut().ok_or("legacy_target")?;
        if job.generation.is_some() && job.generation != current {
            return Err("revoked");
        }
        job.generation = current;
        if current.is_some() || (job.approved && new) {
            return Ok(());
        }
        if self.cfg.trusted_owner_full_access && self.cfg.owner == r.owner_id {
            // New threads bind after thread/start, never to a reservation ID.
            if new {
                return Ok(());
            }
            match self.grant(r, true).await {
                Err("revoked") => {}
                other => return other,
            }
        }
        r.job.as_mut().ok_or("legacy_target")?.confirmation_until = Some(now() + 600);
        self.save(r).await?;
        Err("waiting_confirmation")
    }
    pub(super) async fn prepare(
        &self,
        c: &Client,
        r: &mut Receipt,
    ) -> Result<crate::codex::AttachedThread, Failure> {
        let opts: Options =
            serde_json::from_str(&r.target.requested_alias).map_err(|_| "invalid_request")?;
        let mut j = r.job.clone().ok_or("legacy_target")?;
        if j.creating {
            return Err("thread_creation_unknown");
        }
        if j.updating {
            return Err("settings_unknown");
        }
        if let Some(deadline) = j.confirmation_until {
            return Err(if now() >= deadline {
                "confirmation_expired"
            } else {
                "waiting_confirmation"
            });
        }
        let new = r.target.thread_id.starts_with("new-");
        let catalog = if new || opts.model.is_some() || opts.effort.is_some() {
            Some(self.models(c, true).await?)
        } else {
            None
        };
        let mut actual_effort = None;
        let mut current = None;
        let mut actual_model = None;
        let mut busy = false;
        let cwd = if new {
            if let Some(cwd) = j.cwd.clone() {
                cwd
            } else if let Some(name) = &opts.project {
                let (cwd, id) = cat::resolve(c, name).await?;
                j.project_id = id;
                cwd
            } else {
                format!("{}/{}", cat::solo(), r.request_id)
            }
        } else {
            let t = &r.target.thread_id;
            let list = cat::account(c, false).await?;
            let info = list
                .iter()
                .find(|v| v["id"] == *t)
                .ok_or("unknown_thread")?;
            if !c
                .queue(t)
                .await
                .map_err(|_| "queue_unavailable")?
                .is_empty()
            {
                return Err("foreign_queue");
            }
            let v = resume(c, t).await?;
            busy = v["thread"]["status"]["type"] != "idle";
            current = Some(cat::profile(v["sandbox"]["type"].as_str().unwrap_or(""))?);
            actual_effort = v["reasoningEffort"].as_str().map(String::from);
            actual_model = v["model"].as_str().map(String::from);
            v["cwd"]
                .as_str()
                .or(info["cwd"].as_str())
                .ok_or("unknown_cwd")?
                .to_string()
        };
        if !new && !cat::visible(std::path::Path::new(&cwd)) {
            return Err("project_not_allowed");
        }
        let mut model = opts.model.clone().or(actual_model.clone());
        let profile = match opts.permissions.or(current).unwrap_or(Permissions::Default) {
            Permissions::Default => {
                let conf = cat::rpc(c, "config/read", json!({"cwd":cwd})).await?;
                cat::profile(conf["config"]["sandbox_mode"].as_str().unwrap_or(""))?
            }
            p => p,
        };
        if new && model.is_none() {
            model = catalog
                .as_ref()
                .and_then(|v| v["default"].as_str())
                .map(String::from);
        }
        let effort = match catalog.as_ref() {
            Some(v) => Some(
                select_effort(
                    v,
                    model.as_deref().ok_or("unknown_model")?,
                    opts.effort.as_deref(),
                )?
                .to_owned(),
            ),
            None => None,
        };
        if j.approved
            && (j.cwd.as_ref() != Some(&cwd)
                || j.model != model
                || j.start_effort != effort
                || j.profile != Some(profile))
        {
            return Err("approval_changed");
        }
        j.cwd = Some(cwd.clone());
        j.model = model.clone();
        j.profile = Some(profile);
        j.error = None;
        j.start_effort = effort.clone();
        r.job = Some(j);
        if profile == Permissions::FullAccess {
            self.full_access(r, new).await?;
        }
        let mut j = r.job.clone().ok_or("legacy_target")?;
        self.save(r).await?;
        let effort_change = effort.is_some() && effort != actual_effort;
        let changed = !new && (current != Some(profile) || model != actual_model || effort_change);
        if changed && busy {
            return Err("thread_busy");
        }
        if self.state(&r.request_id).await?.dispatch_deadline <= now() {
            return Err("expired");
        }
        let mut started = None;
        if new {
            cat::make_dir(&cwd)?;
            if let Some(name) = &opts.project
                && j.project_id.is_none()
            {
                let v = cat::rpc(
                    c,
                    "project/create",
                    json!({"name":name,"roots":[{"path":cwd}],"idempotencyKey":r.request_id}),
                )
                .await?;
                j.project_id = Some(
                    v["project"]["id"]
                        .as_str()
                        .ok_or("invalid_project")?
                        .to_owned(),
                );
            }
            let mut p = json!({"cwd":cwd,"sandbox":cat::mode(profile)?,"ephemeral":false,"config":{"model_reasoning_effort":effort}});
            if let Some(m) = &model {
                p["model"] = json!(m)
            }
            if let Some(project) = &j.project_id {
                p["projectId"] = json!(project)
            }
            j.creating = true;
            r.job = Some(j.clone());
            self.save(r).await?;
            let v = cat::rpc(c, "thread/start", p).await.map_err(|e| {
                if e == "codex_rejected" {
                    e
                } else {
                    "thread_creation_unknown"
                }
            })?;
            r.target.thread_id = v["thread"]["id"]
                .as_str()
                .filter(|id| crate::live_check::uuid_shape(id))
                .ok_or("thread_creation_unknown")?
                .to_owned();
            j.creating = false;
            started = Some(v);
            r.job = Some(j.clone());
            self.save(r).await?;
            if profile == Permissions::FullAccess {
                self.grant(r, !j.approved).await?
            }
        } else if changed {
            let mut p = json!({"threadId":r.target.thread_id});
            if current != Some(profile) {
                p["sandboxPolicy"] = cat::policy(profile)?
            }
            if model != actual_model {
                p["model"] = json!(model)
            }
            if effort_change || model != actual_model {
                p["effort"] = json!(effort);
            }
            j.updating = true;
            r.job = Some(j.clone());
            self.save(r).await?;
            cat::rpc(c, "thread/settings/update", p)
                .await
                .map_err(|e| match e {
                    "method_unsupported" | "codex_rejected" => "settings_change_unsupported",
                    _ => "settings_unknown",
                })?;
            j.updating = false;
            j.changed = true;
            r.job = Some(j);
            self.save(r).await?;
        }
        let t = &r.target.thread_id;
        if !c
            .queue(t)
            .await
            .map_err(|_| "queue_unavailable")?
            .is_empty()
        {
            return Err("foreign_queue");
        }
        let v = match started {
            Some(v) => v,
            None => resume(c, t).await?,
        };
        if let Some(expected) = effort
            && v["reasoningEffort"] != expected
        {
            return Err("reasoning_effort_conflict");
        }
        if (changed || new) && v["thread"]["status"]["type"] != "idle" {
            return Err("thread_busy");
        }
        if cat::profile(v["sandbox"]["type"].as_str().unwrap_or(""))? != profile
            || model.as_ref().is_some_and(|m| v["model"] != *m)
            || v["cwd"] != cwd
        {
            return Err("settings_conflict");
        }
        if profile == Permissions::FullAccess && self.generation(&r.target).await?.is_none() {
            return Err("grant_missing");
        }
        Ok(crate::codex::AttachedThread {
            client: c.clone(),
            id: t.clone(),
        })
    }
}

/// Version 4 UUID from the random request ID.
fn session_id(random: &str) -> String {
    format!(
        "{}-{}-4{}-a{}-{}",
        &random[..8],
        &random[8..12],
        &random[12..15],
        &random[15..18],
        &random[18..30]
    )
}

fn select_effort<'a>(
    catalog: &'a Value,
    model: &str,
    requested: Option<&'a str>,
) -> Result<&'a str, Failure> {
    let entry = catalog["models"]
        .as_array()
        .and_then(|rows| rows.iter().find(|v| v["id"] == model))
        .ok_or("unknown_model")?;
    if let Some(e) = requested {
        return entry["efforts"]
            .as_array()
            .filter(|list| list.iter().any(|x| x == e))
            .map(|_| e)
            .ok_or("unsupported_effort");
    }
    entry["default_effort"]
        .as_str()
        .filter(|e| !e.is_empty())
        .ok_or("unknown_model_effort")
}
#[test]
fn effort_tracks_selected_catalog_entry() {
    let c = json!({"models":[{"id":"alpha","default_effort":"low","efforts":["low","high"]},{"id":"beta","default_effort":"medium"},{"id":"gamma"}]});
    assert_eq!(select_effort(&c, "alpha", None), Ok("low"));
    assert_eq!(select_effort(&c, "alpha", Some("high")), Ok("high"));
    assert_eq!(
        select_effort(&c, "alpha", Some("bogus")),
        Err("unsupported_effort")
    );
    assert_eq!(select_effort(&c, "beta", None), Ok("medium"));
    assert!(select_effort(&c, "gamma", None).is_err());
    assert!(select_effort(&c, "missing", None).is_err());
}
