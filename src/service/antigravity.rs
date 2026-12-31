//! Lifecycle of an Antigravity turn. A turn is launched at most once and never resubmitted.
use super::jobs::Options;
use super::*;
use crate::{
    Disproof,
    antigravity::{
        Antigravity,
        output::{self, Scanner, Terminal},
        policy, query,
    },
    claude::{
        control::{self, Claim, Decision, Done},
        unit::{self, FileWatch, State},
    },
    gateway::{Search, Threads},
    storage::{AgentThread, BindOutcome},
};
use std::{collections::BTreeSet, path::Path};

const UNIT_PREFIX: &str = "agent-bridge-antigravity";
/// All Antigravity job directories together. New jobs are refused above it.
const JOBS_LIMIT: u64 = 1024 * 1024 * 1024;
/// Re-inspect a unit even if a signal was lost.
const RECHECK: Duration = Duration::from_secs(600);

fn manager(error: zbus::Error) -> Failure {
    eprintln!("systemd user manager: {error}");
    "manager_unavailable"
}
fn control_error(error: io::Error) -> Failure {
    eprintln!("Antigravity job directory: {error}");
    "control_error"
}

fn unit_name(id: &str) -> String {
    unit::name_for(UNIT_PREFIX, id)
}

#[derive(Default)]
struct Facts {
    cwd: String,
    catalog: Option<Value>,
}

fn project_paths(
    agy: &Antigravity,
    threads: &[AgentThread],
    external: &[query::SessionInfo],
) -> BTreeSet<PathBuf> {
    let known = std::fs::read_dir(cat::projects_root())
        .into_iter()
        .flatten()
        .flatten()
        .map(|entry| entry.path());
    let from_threads = threads.iter().map(|t| PathBuf::from(&t.cwd));
    let from_external = external
        .iter()
        .filter_map(|s| s.cwd.as_deref().map(PathBuf::from));
    let from_config = query::config_projects(&agy.home);
    known
        .chain(from_threads)
        .chain(from_external)
        .chain(from_config)
        .filter(|path| path.to_str().is_some_and(cat::safe))
        .collect()
}

fn project_name(cwd: &Path) -> Option<&str> {
    if cwd.starts_with(cat::solo()) {
        return None;
    }
    cwd.file_name()?.to_str()
}

impl Broker {
    fn antigravity(&self) -> Result<&Antigravity, Failure> {
        self.antigravity.as_ref().ok_or("agent_unavailable")
    }

    async fn antigravity_thread(&self, thread: &str) -> Result<Option<AgentThread>, Failure> {
        let (owner, thread) = (self.cfg.owner.clone(), thread.to_owned());
        self.worker
            .call(move |s| s.agent_thread(&owner, "antigravity-v1", &thread))
            .await
            .map_err(|_| "storage_error")
    }

    async fn antigravity_threads_all(&self) -> Result<Vec<(AgentThread, u64)>, Failure> {
        let owner = self.cfg.owner.clone();
        self.worker
            .call(move |s| s.agent_threads(&owner, "antigravity-v1"))
            .await
            .map_err(|_| "storage_error")
    }

    async fn antigravity_project(&self, name: &str) -> Result<String, Failure> {
        let agy = self.antigravity()?;
        let stored: Vec<AgentThread> = self
            .antigravity_threads_all()
            .await?
            .into_iter()
            .map(|(t, _)| t)
            .collect();
        let external = agy.inspect().await.map(|r| r.sessions).unwrap_or_default();
        let paths = project_paths(agy, &stored, &external);
        let mut found = paths.iter().filter(|p| project_name(p) == Some(name));
        match (found.next(), found.next()) {
            (None, _) => Ok(format!("{}/{name}", cat::projects_root())),
            (Some(path), None) => Ok(path.to_str().ok_or("invalid_project")?.into()),
            _ => Err("ambiguous_project"),
        }
    }

    pub(super) async fn antigravity_models(&self) -> Result<Value, Failure> {
        self.antigravity()?.models(false).await
    }

    pub(super) async fn antigravity_projects(&self, a: Search) -> Result<Value, Failure> {
        let agy = self.antigravity()?;
        let stored: Vec<AgentThread> = self
            .antigravity_threads_all()
            .await?
            .into_iter()
            .map(|(t, _)| t)
            .collect();
        let external = agy.inspect().await.map(|r| r.sessions).unwrap_or_default();
        let rows = project_paths(agy, &stored, &external)
            .iter()
            .filter_map(|path| Some((project_name(path)?, path)))
            .filter(|(name, _)| cat::matches_query(name, &a.query))
            .map(|(name, path)| json!({"name": name, "path": path}))
            .collect();
        cat::page("projects", rows, a.cursor, a.limit)
    }

    pub(super) async fn antigravity_threads(&self, a: Threads) -> Result<Value, Failure> {
        let agy = self.antigravity()?;
        let archived_filter = a.archived.unwrap_or_default();
        let stored = self.antigravity_threads_all().await?;
        let report = agy.inspect().await;
        let mut merged: HashMap<String, (String, Option<String>, bool, bool, u64)> = HashMap::new();
        // Seed with authoritative bridge threads (v0.4.0a).
        for (t, updated) in stored {
            let cwd = PathBuf::from(&t.cwd);
            if !cat::visible(&cwd) {
                continue;
            }
            let continuable = policy::directory(agy, &cwd, None).is_ok_and(|real| real == cwd);
            merged.insert(
                t.thread.clone(),
                ("Untitled".into(), Some(t.cwd), continuable, false, updated),
            );
        }
        // Enrich/add external sessions when inspection succeeded (v0.4.0b).
        if let Ok(ref rep) = report {
            for s in &rep.sessions {
                if s.cwd
                    .as_deref()
                    .is_none_or(|c| !cat::visible(std::path::Path::new(c)))
                {
                    merged.remove(&s.id);
                    continue;
                }
                let cwd_ok = s.db_ok
                    && s.cwd.as_deref().is_some_and(|c| {
                        let p = Path::new(c);
                        policy::directory(agy, p, None).is_ok_and(|real| real == p)
                    });
                merged
                    .entry(s.id.clone())
                    .and_modify(|entry| {
                        entry.0 = s.title.clone();
                        entry.3 = s.archived;
                        if entry.1.is_none() {
                            entry.1 = s.cwd.clone();
                        }
                        if !s.db_ok {
                            entry.2 = false;
                        }
                    })
                    .or_insert_with(|| (s.title.clone(), s.cwd.clone(), cwd_ok, s.archived, 0));
            }
        }
        let mut entries: Vec<_> = merged.into_iter().collect();
        entries.sort_by(|a, b| b.1.4.cmp(&a.1.4).then_with(|| a.0.cmp(&b.0)));

        let mut rows = Vec::new();
        for (id, (title, cwd, continuable, archived, _)) in entries {
            if archived != archived_filter {
                continue;
            }
            let project = cwd.as_deref().map(Path::new).and_then(project_name);
            if !cat::matches_query(&title, &a.query)
                || a.project.as_deref().is_some_and(|n| Some(n) != project)
            {
                continue;
            }
            let status = match &report {
                Err(_) => "unknown",
                Ok(rep) if rep.busy.contains(&id) => "running",
                Ok(rep) if rep.locked.contains(&id) => "open_idle",
                Ok(_) => "unloaded",
            };
            let mut row = json!({
                "id": id,
                "status": status,
                "title": title.chars().take(120).collect::<String>(),
            });
            if let Some(project) = project {
                row["project"] = json!(project);
            }
            if !continuable {
                row["continuable"] = json!(false);
            }
            rows.push(row);
        }
        cat::page("threads", rows, a.cursor, a.limit)
    }

    pub(super) async fn work_antigravity(&self, id: &str) -> Result<(), Failure> {
        if self.state(id).await?.phase == Phase::Accepted {
            self.launch_antigravity(id).await?;
        }
        match self.state(id).await?.phase {
            Phase::Accepted | Phase::Terminal => Ok(()),
            _ => self.follow_antigravity(id).await,
        }
    }

    async fn occupied_antigravity(&self) -> Result<usize, Failure> {
        let owner = self.cfg.owner.clone();
        self.worker
            .call(move |s| {
                let mut count = 0;
                for (id, saved) in s.open_requests()? {
                    if saved.state.phase != Phase::Accepted
                        && s.receipt_by_request(&owner, &id)?.is_some_and(|r| {
                            AgentKind::from_provider(&r.target.provider)
                                == Ok(AgentKind::Antigravity)
                        })
                    {
                        count += 1;
                    }
                }
                Ok(count)
            })
            .await
            .map_err(|_| "storage_error")
    }

    async fn has_open_bound(&self, thread: &str, exclude_id: &str) -> Result<bool, Failure> {
        if thread.starts_with("new-") {
            return Ok(false);
        }
        let owner = self.cfg.owner.clone();
        let thread = thread.to_owned();
        let exclude = exclude_id.to_owned();
        self.worker
            .call(move |s| s.open_bound_request(&owner, "antigravity-v1", &thread, &exclude))
            .await
            .map_err(|_| "storage_error")
    }

    async fn mark_waiting(&self, id: &str, reason: &str) -> Result<(), Failure> {
        let mut r = self.receipt(id).await?;
        if let Some(j) = r.job.as_mut()
            && j.error.as_deref() != Some(reason)
        {
            j.error = Some(reason.into());
            self.save(&r).await?;
        }
        self.apply(id, Event::Blocked(crate::BlockReason::TargetNotReady), None)
            .await?;
        Ok(())
    }

    async fn launch_antigravity(&self, id: &str) -> Result<(), Failure> {
        let agy = self.antigravity()?;
        if !agy.config.enabled {
            return Err("agent_unavailable");
        }
        let (gate, facts, expiry) = loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let state = self.state(id).await?;
            if state.phase != Phase::Accepted {
                return Ok(());
            }
            if now() >= state.dispatch_deadline {
                self.apply(id, Event::DispatchDeadlineExpired, None).await?;
                return Ok(());
            }
            let r = self.receipt(id).await?;
            let bound_busy = self.has_open_bound(&r.target.thread_id, id).await?;
            if bound_busy {
                self.mark_waiting(id, "target_busy").await?;
                let left = state.dispatch_deadline.saturating_sub(now());
                let _ = tokio::time::timeout(Duration::from_secs(left.max(1)), changed).await;
                continue;
            }
            if self.occupied_antigravity().await? < agy.config.max_parallel {
                // Slow helpers run before taking `self.gate`.
                let facts = self.inspect_antigravity(&r).await?;
                let opts: Options = serde_json::from_str(&r.target.requested_alias)
                    .map_err(|_| "invalid_request")?;
                let stored = self.antigravity_thread(&r.target.thread_id).await?;
                let stored_profile = stored
                    .as_ref()
                    .and_then(|t| serde_json::from_value(json!(t.profile)).ok());
                let effective_profile = opts
                    .permissions
                    .filter(|p| *p != Permissions::Default)
                    .or(stored_profile);
                // Refresh and read expiry fresh in the iteration that goes on to acquire the gate.
                let expiry = if effective_profile != Some(Permissions::FullAccess) {
                    Some(agy.ensure_fresh_token().await?)
                } else {
                    None
                };
                let gate = self.gate.lock().await;
                // Re-check BOTH occupancy and open-bound-UUID under `self.gate`.
                if self.occupied_antigravity().await? < agy.config.max_parallel
                    && !self.has_open_bound(&r.target.thread_id, id).await?
                {
                    break (gate, facts, expiry);
                }
            }
            changed.await;
        };
        let mut receipt = self.receipt(id).await?;
        let state = self.apply(id, Event::RecheckAccepted, None).await?;
        if state.request.state.phase != Phase::Accepted {
            return Ok(());
        }
        self.prepare_antigravity(&mut receipt, facts).await?;
        let name = id.to_owned();
        let message = self
            .worker
            .call(move |s| s.payloads(&name))
            .await
            .map_err(|_| "storage_error")?
            .and_then(|p| p.message)
            .ok_or("missing_message")?;
        let encoded = query::encode_message(&message)?;
        let job = receipt.job.clone().ok_or("legacy_target")?;
        let profile = job.profile.ok_or("permissions_required")?;
        let runtime_secs = if profile == Permissions::FullAccess {
            agy.config.runtime_max
        } else {
            let exp = expiry.ok_or("login_unavailable")?;
            let left = exp
                .checked_sub(now())
                .and_then(|l| l.checked_sub(query::TOKEN_MARGIN_SECS))
                .filter(|l| *l >= 60)
                .ok_or("login_renewal_required")?;
            agy.config.runtime_max.min(left)
        };
        let turn = policy::Turn {
            id,
            conversation_id: (!job.new_session).then_some(receipt.target.thread_id.as_str()),
            cwd: job.cwd.as_deref().ok_or("unknown_cwd")?,
            model: job.model.as_deref(),
            effort: job.start_effort.as_deref(),
            profile,
            runtime_secs,
        };
        let dir = control::directory(&agy.config.jobs, id).map_err(control_error)?;
        let properties = policy::properties(agy, &turn, &dir)?;
        if control::usage(&agy.config.jobs).map_err(control_error)? >= JOBS_LIMIT {
            return Err("storage_limit");
        }
        let reserved = self
            .apply_all(
                id,
                vec![Event::SubscriptionReady, Event::ReserveDispatch],
                None,
                Some(receipt.clone()),
                None,
            )
            .await?;
        if !reserved.actions.contains(&Action::SubmitMessage) {
            return Ok(());
        }
        drop(gate);
        if let Err(error) = control::create(&agy.config.jobs, id, &encoded) {
            control_error(error);
        } else if let Err(error) = agy.units.start(&unit_name(id), properties).await {
            manager(error);
        }
        Ok(())
    }

    async fn inspect_antigravity(&self, r: &Receipt) -> Result<Facts, Failure> {
        let agy = self.antigravity()?;
        let opts: Options =
            serde_json::from_str(&r.target.requested_alias).map_err(|_| "invalid_request")?;
        let job = r.job.as_ref().ok_or("legacy_target")?;
        let mut facts = Facts::default();
        if job.new_session {
            facts.cwd = match &opts.project {
                Some(name) => self.antigravity_project(name).await?,
                None => format!("{}/{}", cat::solo(), r.request_id),
            };
        } else {
            let thread = &r.target.thread_id;
            let report = agy.inspect().await?;
            if report.busy.contains(thread) || report.locked.contains(thread) {
                return Err("thread_busy");
            }
            if let Some(stored) = self.antigravity_thread(thread).await? {
                facts.cwd = stored.cwd;
            } else if let Some(ext) = report.sessions.iter().find(|s| s.id == *thread) {
                if !ext.db_ok {
                    return Err("unknown_cwd");
                }
                facts.cwd = ext.cwd.clone().ok_or("unknown_cwd")?;
            } else {
                return Err("unknown_thread");
            }
        }
        if opts.model.is_some() || opts.effort.is_some() {
            facts.catalog = Some(agy.models(false).await?);
        }
        Ok(facts)
    }

    async fn prepare_antigravity(&self, r: &mut Receipt, facts: Facts) -> Result<(), Failure> {
        let opts: Options =
            serde_json::from_str(&r.target.requested_alias).map_err(|_| "invalid_request")?;
        let mut job = r.job.clone().ok_or("legacy_target")?;
        if let Some(deadline) = job.confirmation_until {
            return Err(if now() >= deadline {
                "confirmation_expired"
            } else {
                "waiting_confirmation"
            });
        }
        let cwd = facts.cwd;
        let stored = self.antigravity_thread(&r.target.thread_id).await?;
        let stored_profile = stored
            .as_ref()
            .and_then(|t| serde_json::from_value(json!(t.profile)).ok());
        let profile = opts
            .permissions
            .filter(|p| *p != Permissions::Default)
            .or(stored_profile)
            .ok_or("permissions_required")?;
        policy::mode(profile)?;
        let old_model = stored.as_ref().and_then(|t| t.model.clone());
        let model = opts.model.or(old_model.clone());
        let effort = opts.effort.or_else(|| {
            stored
                .filter(|_| model == old_model)
                .and_then(|t| t.effort.clone())
        });
        if let Some(catalog) = facts.catalog {
            query::validate(&catalog, model.as_deref(), effort.as_deref())?;
        }
        if job.approved
            && (job.cwd.as_ref() != Some(&cwd)
                || job.model != model
                || job.start_effort != effort
                || job.profile != Some(profile))
        {
            return Err("approval_changed");
        }
        job.cwd = Some(cwd.clone());
        job.model = model;
        job.start_effort = effort;
        job.profile = Some(profile);
        job.error = None;
        let new = job.new_session;
        r.job = Some(job);
        if profile == Permissions::FullAccess {
            // New Antigravity threads bind their grant atomically at `init`, not before launch.
            self.full_access(r, new).await?;
            if !new && self.generation(&r.target).await?.is_none() {
                return Err("grant_missing");
            }
        }
        if new {
            cat::make_dir(&cwd)?;
        }
        let real = policy::directory(self.antigravity()?, Path::new(&cwd), Some(profile))?;
        if real != Path::new(&cwd) {
            return Err("project_not_allowed");
        }
        Ok(())
    }

    async fn follow_antigravity(&self, id: &str) -> Result<(), Failure> {
        let agy = self.antigravity()?;
        let mut receipt = self.receipt(id).await?;
        let job = receipt.job.as_ref().ok_or("legacy_target")?;
        let cwd = job.cwd.clone().ok_or("unknown_cwd")?;
        let profile = job.profile.ok_or("permissions_required")?;
        let created_by_bridge = job.created_by_bridge;
        let dir = control::directory(&agy.config.jobs, id).map_err(control_error)?;
        let name = unit_name(id);
        let mut signals = agy.units.watch(&name).await.map_err(manager)?;
        let mut output: Option<(Scanner, FileWatch)> = None;
        let mut stopped = false;
        let mut bind_conflict = false;
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let state = self.state(id).await?;
            if state.phase == Phase::Terminal {
                return Ok(());
            }
            let unit = agy.units.state(&name).await.map_err(manager)?;
            let claim = match control::claim(&dir, id).map_err(control_error)? {
                Some(claim) => Some(claim),
                None if state.phase != Phase::Dispatching => return Err("claim_missing"),
                None => {
                    let cause = if state.revocation != crate::Revocation::None {
                        Some(Disproof::Revoked)
                    } else if state.cancel != crate::CancelState::None {
                        Some(Disproof::Cancelled)
                    } else if unit != State::Busy {
                        Some(Disproof::NotStarted)
                    } else {
                        None
                    };
                    cause
                        .map(|cause| control::disarm(&agy.config.jobs, id, cause))
                        .transpose()
                        .map_err(control_error)?
                }
            };
            if let Some(claim) = claim {
                if let Decision::DispatchDisarmed(cause) = claim.decision {
                    return self.disarmed_antigravity(id, &dir, cause).await;
                }
                if state.phase == Phase::Dispatching {
                    self.apply(id, Event::TurnObserved(id.into()), None).await?;
                }
                if output.is_none() {
                    let path = dir.join(control::OUTPUT);
                    let watch = FileWatch::new(&path).map_err(control_error)?;
                    let file = control::open(&path).map_err(control_error)?;
                    let expected = (!receipt.target.thread_id.starts_with("new-"))
                        .then(|| receipt.target.thread_id.clone());
                    let scanner = Scanner::new(file, expected, created_by_bridge);
                    output = Some((scanner, watch));
                }
                let (mut scanner, watch) = output.take().ok_or("control_error")?;
                let ended = unit != State::Busy;
                let (mut scanner, steps) = tokio::task::spawn_blocking(move || {
                    let steps = scanner.advance(ended);
                    (scanner, steps)
                })
                .await
                .map_err(|_| "internal_error")?;
                let steps = steps.map_err(control_error)?;

                // Atomically bind `conversation_id` on `init` (also runs during recovery if ended).
                if receipt.target.thread_id.starts_with("new-")
                    && let Some(init) = &scanner.summary.init
                {
                    let owner = self.cfg.owner.clone();
                    let req_id = id.to_owned();
                    let cid = init.conversation_id.clone();
                    let trusted = self.cfg.trusted_owner_full_access;
                    match self
                        .worker
                        .call(move |s| {
                            s.bind_antigravity_thread(&owner, &req_id, &cid, trusted, now())
                        })
                        .await
                        .map_err(|_| "storage_error")?
                    {
                        BindOutcome::Bound(updated) => {
                            receipt = *updated;
                            self.changed.notify_waiters();
                        }
                        BindOutcome::Conflict => {
                            bind_conflict = true;
                        }
                    }
                }

                let trusted = !bind_conflict
                    && scanner
                        .summary
                        .init
                        .as_ref()
                        .is_none_or(|init| policy::matches(init, &cwd, profile));
                let too_long = std::fs::metadata(dir.join(control::OUTPUT))
                    .map_err(control_error)?
                    .len()
                    >= output::FILE_LIMIT;
                if ended {
                    let done = control::done(&dir, &claim).map_err(control_error)?;
                    let verdict = if too_long {
                        failed(id, "output_limit")
                    } else if bind_conflict {
                        failed(id, "grant_conflict")
                    } else if !trusted {
                        failed(id, "settings_mismatch")
                    } else {
                        verdict(id, &mut scanner.summary, done.as_ref())
                    };
                    return self.settle_antigravity(&receipt, &dir, verdict).await;
                }
                if scanner.summary.mixed && state.integrity != crate::Integrity::MixedInput {
                    self.apply(id, Event::ForeignInput { turn_id: id.into() }, None)
                        .await?;
                } else if trusted && !scanner.summary.mixed && scanner.summary.broken.is_none() {
                    for step in steps {
                        self.step(id, step);
                    }
                }
                if (too_long || !trusted) && !stopped {
                    agy.units.stop(&name).await.map_err(manager)?;
                    stopped = true;
                }
                output = Some((scanner, watch));
            }
            tokio::select! {
                event = signals.next() => event.map_err(manager)?,
                event = async {
                    match &output {
                        Some((_, watch)) => watch.next().await,
                        None => std::future::pending().await,
                    }
                } => event.map_err(control_error)?,
                _ = changed, if output.is_none() => {}
                _ = tokio::time::sleep(RECHECK) => {}
            }
        }
    }

    async fn disarmed_antigravity(
        &self,
        id: &str,
        dir: &Path,
        cause: Disproof,
    ) -> Result<(), Failure> {
        self.apply(id, Event::DispatchDisproved(cause), None)
            .await?;
        control::strip(dir);
        Ok(())
    }

    pub(super) async fn cancel_antigravity(&self, id: &str) -> Result<(), Failure> {
        let agy = self.antigravity()?;
        let claim =
            control::disarm(&agy.config.jobs, id, Disproof::Cancelled).map_err(control_error)?;
        match claim.decision {
            Decision::DispatchDisarmed(cause) => {
                let dir = control::directory(&agy.config.jobs, id).map_err(control_error)?;
                self.disarmed_antigravity(id, &dir, cause).await
            }
            Decision::ExecutionClaimed => {
                self.apply(id, Event::TurnObserved(id.into()), None).await?;
                Err("active_cancel_unsupported")
            }
        }
    }

    async fn settle_antigravity(
        &self,
        receipt: &Receipt,
        dir: &Path,
        (events, answer): Verdict,
    ) -> Result<(), Failure> {
        let id = receipt.request_id.clone();
        let completed = answer.is_some();
        let warning = if completed && !receipt.target.thread_id.starts_with("new-") {
            match self.antigravity()?.inspect().await {
                Ok(rep)
                    if rep.busy.contains(&receipt.target.thread_id)
                        || rep.locked.contains(&receipt.target.thread_id) =>
                {
                    Some(Some("concurrent_session".to_owned()))
                }
                Ok(_) => Some(None),
                Err(_) => Some(Some("session_check_failed".to_owned())),
            }
        } else {
            None
        };
        let mut all = vec![Event::TurnObserved(id.clone())];
        all.extend(events);
        // Never pass a cached `Receipt` here: `apply_attached` re-reads the authoritative
        // rebound receipt inside the transaction to attach `warning` and upsert `agent_threads`.
        self.apply_attached(
            &id,
            all,
            answer,
            ApplyExtra {
                warning,
                update_thread_from_receipt: completed,
                ..Default::default()
            },
        )
        .await?;
        if let Err(error) = std::fs::remove_dir_all(dir) {
            control_error(error);
        }
        Ok(())
    }

    pub(super) async fn require_stopped_antigravity(&self, id: &str) -> Result<(), Failure> {
        let units = &self.antigravity()?.units;
        match units.state(&unit_name(id)).await.map_err(manager)? {
            State::Busy => Err("still_running"),
            _ => Ok(()),
        }
    }

    pub(super) async fn stop_antigravity(&self, id: &str) -> Result<(), Failure> {
        let units = &self.antigravity()?.units;
        units.stop(&unit_name(id)).await.map_err(manager)
    }

    pub(super) async fn tidy_antigravity(&self) -> Result<(), Failure> {
        let Some(agy) = &self.antigravity else {
            return Ok(());
        };
        let boot = control::boot_id().map_err(control_error)?;
        for entry in std::fs::read_dir(&agy.config.jobs).map_err(control_error)? {
            let entry = entry.map_err(control_error)?;
            let Some(id) = entry.file_name().to_str().map(String::from) else {
                continue;
            };
            if id.starts_with(query::PREFIX) {
                let _ = std::fs::remove_dir_all(entry.path());
                continue;
            }
            let Ok(state) = self.state(&id).await else {
                continue;
            };
            if state.phase != Phase::Terminal {
                continue;
            }
            let dir = entry.path();
            let keep = match control::claim(&dir, &id) {
                Ok(Some(Claim {
                    decision: Decision::DispatchDisarmed(_),
                    boot_id,
                    ..
                })) => boot_id == boot || state.content_deadline.is_none_or(|d| now() < d),
                Ok(_) => false,
                Err(_) => true,
            };
            if keep {
                control::strip(&dir);
            } else if let Err(error) = std::fs::remove_dir_all(&dir) {
                control_error(error);
            }
        }
        Ok(())
    }
}

type Verdict = (Vec<Event>, Option<String>);

fn ended(id: &str, end: TurnEnd) -> Verdict {
    let turn_id = id.into();
    (vec![Event::TurnEnded { turn_id, end }], None)
}
fn failed(id: &str, reason: &str) -> Verdict {
    ended(id, TurnEnd::FailedWith(reason.into()))
}

fn verdict(id: &str, summary: &mut output::Summary, done: Option<&Done>) -> Verdict {
    let Some(done) = done.filter(|d| {
        d.exit_code == "exited"
            && matches!(d.service_result.as_str(), "success" | "exit-code")
            && !matches!(d.exit_status.as_str(), "130" | "143")
    }) else {
        return ended(
            id,
            TurnEnd::Interrupted {
                confirmed_cancel_operation: None,
            },
        );
    };
    let answer = match summary.terminal.take() {
        None => return failed(id, summary.error.unwrap_or("antigravity_exit")),
        Some(Terminal::Interrupted) => {
            return ended(
                id,
                TurnEnd::Interrupted {
                    confirmed_cancel_operation: None,
                },
            );
        }
        Some(Terminal::Failed) => return failed(id, summary.error.unwrap_or("antigravity_error")),
        Some(Terminal::TooLarge) => return failed(id, "result_too_large"),
        Some(Terminal::Answer(answer)) => answer,
    };
    let clean = summary.broken.is_none() && summary.init.is_some() && done.exit_status == "0";
    if !clean {
        eprintln!(
            "Antigravity result withheld for {id}: {}, exit status {}",
            summary.broken.unwrap_or("consistent stream"),
            done.exit_status
        );
    }
    let released = clean && !summary.mixed;
    let (mut events, _) = ended(
        id,
        TurnEnd::Completed {
            result_complete: released,
        },
    );
    let turn_id = id.into();
    if summary.mixed {
        events.insert(0, Event::ForeignInput { turn_id });
    } else if released {
        events.insert(0, Event::IntegrityConfirmed { turn_id });
    }
    (events, released.then_some(answer))
}
