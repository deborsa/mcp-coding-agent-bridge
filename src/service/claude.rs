//! Lifecycle of a Claude turn. A turn is launched at most once and never resubmitted.
use super::jobs::Options;
use super::*;
use crate::{
    Disproof,
    claude::{
        Claude,
        control::{self, Claim, Decision, Done},
        output::{self, Scanner, Terminal},
        policy, query,
        sessions::{self, Session},
        unit::{self, FileWatch, State},
    },
    gateway::{Search, Threads},
    storage::AgentThread,
};
use std::{collections::BTreeSet, path::Path};

/// All job directories together. New jobs are refused above it.
const JOBS_LIMIT: u64 = 1024 * 1024 * 1024;
/// Re-inspect a unit even if a signal was lost.
const RECHECK: Duration = Duration::from_secs(600);

fn manager(error: zbus::Error) -> Failure {
    eprintln!("systemd user manager: {error}");
    "manager_unavailable"
}
fn control_error(error: io::Error) -> Failure {
    eprintln!("Claude job directory: {error}");
    "control_error"
}

#[derive(Default)]
struct Facts {
    cwd: String,
    catalog: Option<Value>,
}

/// Directories of both agents. Claude has no project registry of its own.
fn project_paths(sessions: &[Session]) -> BTreeSet<PathBuf> {
    let known = std::fs::read_dir(cat::projects_root())
        .into_iter()
        .flatten()
        .flatten()
        .map(|entry| entry.path());
    known
        .chain(sessions.iter().filter_map(|s| s.cwd.clone()))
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
    fn sessions(&self) -> Result<Vec<Session>, Failure> {
        sessions::list(&self.claude()?.transcripts()).map_err(|_| "history_unavailable")
    }

    fn claude_project(&self, name: &str) -> Result<String, Failure> {
        let paths = project_paths(&self.sessions()?);
        let mut found = paths.iter().filter(|p| project_name(p) == Some(name));
        match (found.next(), found.next()) {
            (None, _) => Ok(format!("{}/{name}", cat::projects_root())),
            (Some(path), None) => Ok(path.to_str().ok_or("invalid_project")?.into()),
            _ => Err("ambiguous_project"),
        }
    }

    pub(super) async fn claude_models(&self) -> Result<Value, Failure> {
        let mut models = self.claude()?.models(false).await?;
        if let Some(models) = models.as_object_mut() {
            models.remove("default_efforts");
        }
        Ok(models)
    }

    pub(super) fn claude_projects(&self, a: Search) -> Result<Value, Failure> {
        let rows = project_paths(&self.sessions()?)
            .iter()
            .filter_map(|path| Some((project_name(path)?, path)))
            .filter(|(name, _)| cat::matches_query(name, &a.query))
            .map(|(name, path)| json!({"name":name,"path":path}))
            .collect();
        cat::page("projects", rows, a.cursor, a.limit)
    }

    pub(super) async fn claude_threads(&self, a: Threads) -> Result<Value, Failure> {
        let claude = self.claude()?;
        // Claude has no archive.
        let sessions = if a.archived.unwrap_or_default() {
            Vec::new()
        } else {
            self.sessions()?
        };
        let open = claude.open_sessions().await;
        let mut rows = Vec::new();
        for session in sessions {
            let cwd = session.cwd.as_deref();
            if cwd.is_none_or(|c| !cat::visible(c)) {
                continue;
            }
            let title = session.title.as_deref().unwrap_or("Untitled");
            let project = cwd.and_then(project_name);
            if !cat::matches_query(title, &a.query)
                || a.project.as_deref().is_some_and(|n| Some(n) != project)
            {
                continue;
            }
            let status = match &open {
                Err(_) => "unknown",
                Ok(open) => match open
                    .iter()
                    .find(|o| o.session_id.as_deref() == Some(&session.id))
                {
                    None => "unloaded",
                    Some(o) if o.status.as_deref() == Some("idle") => "open_idle",
                    Some(_) => "running",
                },
            };
            let mut row = json!({"id":session.id,"status":status,
                "title":title.chars().take(120).collect::<String>()});
            if let Some(project) = project {
                row["project"] = json!(project);
            }
            if !cwd.is_some_and(|c| policy::directory(claude, c, None).is_ok_and(|real| real == c))
            {
                row["continuable"] = json!(false);
            }
            rows.push(row);
        }
        cat::page("threads", rows, a.cursor, a.limit)
    }

    fn claude(&self) -> Result<&Claude, Failure> {
        self.claude.as_ref().ok_or("agent_unavailable")
    }

    pub(super) async fn work_claude(&self, id: &str) -> Result<(), Failure> {
        if self.state(id).await?.phase == Phase::Accepted {
            self.launch(id).await?;
        }
        match self.state(id).await?.phase {
            Phase::Accepted | Phase::Terminal => Ok(()),
            _ => self.follow(id).await,
        }
    }

    /// Requests that run or may run, including those left over from before a restart.
    async fn occupied(&self) -> Result<usize, Failure> {
        let owner = self.cfg.owner.clone();
        self.worker
            .call(move |s| {
                let mut count = 0;
                for (id, saved) in s.open_requests()? {
                    if saved.state.phase != Phase::Accepted
                        && s.receipt_by_request(&owner, &id)?.is_some_and(|r| {
                            AgentKind::from_provider(&r.target.provider) == Ok(AgentKind::Claude)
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

    async fn launch(&self, id: &str) -> Result<(), Failure> {
        let claude = self.claude()?;
        if !claude.config.enabled {
            return Err("agent_unavailable");
        }
        let (gate, facts) = loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if self.state(id).await?.phase != Phase::Accepted {
                return Ok(());
            }
            if self.occupied().await? < claude.config.max_parallel {
                // Helper units are slow, so they run before the gate is taken.
                let facts = self.inspect(&self.receipt(id).await?).await?;
                let gate = self.gate.lock().await;
                if self.occupied().await? < claude.config.max_parallel {
                    break (gate, facts);
                }
            }
            // Other agents must not wait for a free Claude slot.
            changed.await;
        };
        let mut receipt = self.receipt(id).await?;
        let state = self.apply(id, Event::RecheckAccepted, None).await?;
        if state.request.state.phase != Phase::Accepted {
            return Ok(());
        }
        self.prepare_claude(&mut receipt, facts).await?;
        let name = id.to_owned();
        let message = self
            .worker
            .call(move |s| s.payloads(&name))
            .await
            .map_err(|_| "storage_error")?
            .and_then(|p| p.message)
            .ok_or("missing_message")?;
        let job = receipt.job.clone().ok_or("legacy_target")?;
        let title = title(&message);
        let turn = policy::Turn {
            id,
            session: &receipt.target.thread_id,
            new_session: job.new_session,
            title: Some(&title),
            cwd: job.cwd.as_deref().ok_or("unknown_cwd")?,
            model: job.model.as_deref(),
            effort: job.start_effort.as_deref(),
            profile: job.profile.ok_or("permissions_required")?,
        };
        let dir = control::directory(&claude.config.jobs, id).map_err(control_error)?;
        let properties = policy::properties(claude, &turn, &dir)?;
        if control::usage(&claude.config.jobs).map_err(control_error)? >= JOBS_LIMIT {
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
        // From here on nothing decides by itself. `follow` reads the claim, and only
        // a won disarming claim proves that the turn did not and will not run.
        if let Err(error) = control::create(&claude.config.jobs, id, &message) {
            control_error(error);
        } else if let Err(error) = claude.units.start(&unit::name(id), properties).await {
            manager(error);
        }
        Ok(())
    }

    /// Facts that need helper units or the file system. Fails closed.
    async fn inspect(&self, r: &Receipt) -> Result<Facts, Failure> {
        let claude = self.claude()?;
        let opts: Options =
            serde_json::from_str(&r.target.requested_alias).map_err(|_| "invalid_request")?;
        let job = r.job.as_ref().ok_or("legacy_target")?;
        let mut facts = Facts::default();
        if job.new_session {
            facts.cwd = match &opts.project {
                Some(name) => self.claude_project(name)?,
                None => format!("{}/{}", cat::solo(), r.request_id),
            };
        } else {
            let thread = &r.target.thread_id;
            let session = sessions::find(&claude.transcripts(), thread)
                .map_err(|_| "ambiguous_thread")?
                .ok_or("unknown_thread")?;
            let cwd = session.cwd.ok_or("unknown_cwd")?;
            facts.cwd = cwd.to_str().ok_or("unknown_cwd")?.into();
            if self.in_use(thread, &facts.cwd).await? {
                return Err("thread_busy");
            }
        }
        if opts.model.is_some() || opts.effort.is_some() {
            facts.catalog = Some(claude.models(false).await?);
        }
        Ok(facts)
    }

    /// Whether another process has this session open, or might have.
    async fn in_use(&self, thread: &str, cwd: &str) -> Result<bool, Failure> {
        Ok(self
            .claude()?
            .open_sessions()
            .await?
            .iter()
            .any(|open| match &open.session_id {
                Some(id) => id == thread,
                None => open.cwd.as_deref().is_none_or(|other| other == cwd),
            }))
    }

    async fn prepare_claude(&self, r: &mut Receipt, facts: Facts) -> Result<(), Failure> {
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
        // Settings of the last turn. Threads started elsewhere have none here.
        let stored = self.claude_thread(&r.target.thread_id).await?;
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
        // An effort belongs to its model and is not carried over to another one.
        let effort = opts.effort.or_else(|| {
            stored
                .filter(|_| model == old_model)
                .and_then(|t| t.effort.clone())
        });
        if let Some(catalog) = facts.catalog {
            query::validate(&catalog, model.as_deref(), effort.as_deref())?;
        }
        job.cwd = Some(cwd.clone());
        job.model = model;
        job.start_effort = effort;
        job.profile = Some(profile);
        job.error = None;
        r.job = Some(job);
        if profile == Permissions::FullAccess {
            // The session ID is final since acceptance, so the grant binds directly.
            self.full_access(r, false).await?;
            if self.generation(&r.target).await?.is_none() {
                return Err("grant_missing");
            }
        }
        if r.job.as_ref().is_some_and(|j| j.new_session) {
            cat::make_dir(&cwd)?;
        }
        // Resolved again directly before the launch, a stored path may have been replaced.
        let real = policy::directory(self.claude()?, Path::new(&cwd), Some(profile))?;
        if real != Path::new(&cwd) {
            return Err("project_not_allowed");
        }
        Ok(())
    }

    async fn claude_thread(&self, thread: &str) -> Result<Option<AgentThread>, Failure> {
        let (owner, thread) = (self.cfg.owner.clone(), thread.to_owned());
        self.worker
            .call(move |s| s.agent_thread(&owner, "claude-v1", &thread))
            .await
            .map_err(|_| "storage_error")
    }

    /// Observe a reserved turn until its end. Serves normal operation and recovery alike.
    async fn follow(&self, id: &str) -> Result<(), Failure> {
        let claude = self.claude()?;
        let receipt = self.receipt(id).await?;
        let job = receipt.job.as_ref().ok_or("legacy_target")?;
        let cwd = job.cwd.as_deref().ok_or("unknown_cwd")?;
        let profile = job.profile.ok_or("permissions_required")?;
        let dir = control::directory(&claude.config.jobs, id).map_err(control_error)?;
        let name = unit::name(id);
        let mut signals = claude.units.watch(&name).await.map_err(manager)?;
        let mut output: Option<(Scanner, FileWatch)> = None;
        let mut stopped = false;
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let state = self.state(id).await?;
            if state.phase == Phase::Terminal {
                return Ok(());
            }
            let unit = claude.units.state(&name).await.map_err(manager)?;
            // Read after the unit state: an ended unit can no longer change the claim.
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
                        .map(|cause| control::disarm(&claude.config.jobs, id, cause))
                        .transpose()
                        .map_err(control_error)?
                }
            };
            if let Some(claim) = claim {
                if let Decision::DispatchDisarmed(cause) = claim.decision {
                    return self.disarmed(id, &dir, cause).await;
                }
                if state.phase == Phase::Dispatching {
                    self.apply(id, Event::TurnObserved(id.into()), None).await?;
                }
                if output.is_none() {
                    let path = dir.join(control::OUTPUT);
                    // Watch first, so output written before the first scan is not missed.
                    let watch = FileWatch::new(&path).map_err(control_error)?;
                    let file = control::open(&path).map_err(control_error)?;
                    let scanner = Scanner::new(file, receipt.target.thread_id.clone());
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
                let trusted = scanner
                    .summary
                    .init
                    .as_ref()
                    .is_none_or(|init| policy::matches(init, cwd, profile));
                let too_long = std::fs::metadata(dir.join(control::OUTPUT))
                    .map_err(control_error)?
                    .len()
                    >= output::FILE_LIMIT;
                if ended {
                    let done = control::done(&dir, &claim).map_err(control_error)?;
                    let verdict = if too_long {
                        failed(id, "output_limit")
                    } else if !trusted {
                        failed(id, "settings_mismatch")
                    } else {
                        verdict(id, &mut scanner.summary, done.as_ref())
                    };
                    return self.settle(&receipt, &dir, verdict).await;
                }
                if scanner.summary.mixed && state.integrity != crate::Integrity::MixedInput {
                    let event = Event::ForeignInput { turn_id: id.into() };
                    self.apply(id, event, None).await?;
                } else if trusted && !scanner.summary.mixed && scanner.summary.broken.is_none() {
                    for step in steps {
                        self.step(id, step);
                    }
                }
                if (too_long || !trusted) && !stopped {
                    claude.units.stop(&name).await.map_err(manager)?;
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
                // Cancellation and revocation only matter until the turn is claimed.
                _ = changed, if output.is_none() => {}
                _ = tokio::time::sleep(RECHECK) => {}
            }
        }
    }

    async fn disarmed(&self, id: &str, dir: &Path, cause: Disproof) -> Result<(), Failure> {
        self.apply(id, Event::DispatchDisproved(cause), None)
            .await?;
        control::strip(dir);
        Ok(())
    }

    /// Try to end a reserved request before it runs. The claim decides the race.
    pub(super) async fn cancel_claude(&self, id: &str) -> Result<(), Failure> {
        let claude = self.claude()?;
        let claim =
            control::disarm(&claude.config.jobs, id, Disproof::Cancelled).map_err(control_error)?;
        match claim.decision {
            Decision::DispatchDisarmed(cause) => {
                let dir = control::directory(&claude.config.jobs, id).map_err(control_error)?;
                self.disarmed(id, &dir, cause).await
            }
            Decision::ExecutionClaimed => {
                self.apply(id, Event::TurnObserved(id.into()), None).await?;
                Err("active_cancel_unsupported")
            }
        }
    }

    async fn settle(
        &self,
        receipt: &Receipt,
        dir: &Path,
        (events, answer): Verdict,
    ) -> Result<(), Failure> {
        let id = receipt.request_id.clone();
        let job = receipt.job.clone().ok_or("legacy_target")?;
        let completed = answer.is_some();
        let mut receipt = receipt.clone();
        if completed {
            // A session opened meanwhile cannot change this answer, but may fork the history.
            let warning = match self
                .in_use(&receipt.target.thread_id, job.cwd.as_deref().unwrap_or(""))
                .await
            {
                Ok(false) => None,
                Ok(true) => Some("concurrent_session"),
                Err(_) => Some("session_check_failed"),
            };
            if let Some(job) = receipt.job.as_mut() {
                job.warning = warning.map(String::from);
            }
        }
        let mut all = vec![Event::TurnObserved(id.clone())];
        all.extend(events);
        let thread = match (completed, &job.cwd, job.profile) {
            (true, Some(cwd), Some(profile)) => Some(AgentThread {
                owner: receipt.owner_id.clone(),
                provider: receipt.target.provider.clone(),
                thread: receipt.target.thread_id.clone(),
                cwd: cwd.clone(),
                model: job.model.clone(),
                effort: job.start_effort.clone(),
                profile: json!(profile).as_str().unwrap_or_default().into(),
            }),
            _ => None,
        };
        self.apply_all(&id, all, answer, Some(receipt), thread)
            .await?;
        if let Err(error) = std::fs::remove_dir_all(dir) {
            control_error(error);
        }
        Ok(())
    }

    /// Local `mark-lost` and `close` must not release a thread whose turn may still run.
    pub(super) async fn require_stopped(&self, id: &str) -> Result<(), Failure> {
        let units = &self.claude()?.units;
        match units.state(&unit::name(id)).await.map_err(manager)? {
            State::Busy => Err("still_running"),
            _ => Ok(()),
        }
    }

    pub(super) async fn stop_claude(&self, id: &str) -> Result<(), Failure> {
        let units = &self.claude()?.units;
        units.stop(&unit::name(id)).await.map_err(manager)
    }

    /// Remove directories whose request is finished. The claim of a disarmed launch stays
    /// for the retention period and until a reboot, so a delayed start still finds it.
    pub(super) async fn tidy_claude(&self) -> Result<(), Failure> {
        let Some(claude) = &self.claude else {
            return Ok(());
        };
        let boot = control::boot_id().map_err(control_error)?;
        for entry in std::fs::read_dir(&claude.config.jobs).map_err(control_error)? {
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

/// The first line of the message, so the owner recognizes the session in Claude's lists.
fn title(message: &str) -> String {
    let line: String = message
        .lines()
        .map(str::trim)
        .find(|line| !line.is_empty())
        .unwrap_or("Bridge")
        .chars()
        .filter(|c| !c.is_control())
        .collect();
    if line.chars().count() <= 60 {
        return line;
    }
    let short: String = line.chars().take(59).collect();
    format!("{}…", short.trim_end())
}

/// Events that end the request, and the answer if it may be stored.
type Verdict = (Vec<Event>, Option<String>);

fn ended(id: &str, end: TurnEnd) -> Verdict {
    let turn_id = id.into();
    (vec![Event::TurnEnded { turn_id, end }], None)
}
fn failed(id: &str, reason: &str) -> Verdict {
    ended(id, TurnEnd::FailedWith(reason.into()))
}

/// Judge a finished turn. Only a clean exit with one consistent answer is released.
fn verdict(id: &str, summary: &mut output::Summary, done: Option<&Done>) -> Verdict {
    let Some(done) = done.filter(|d| {
        d.exit_code == "exited"
            && matches!(d.service_result.as_str(), "success" | "exit-code")
            // Exit codes after SIGINT and SIGTERM.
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
        None => return failed(id, summary.error.unwrap_or("claude_exit")),
        Some(Terminal::Failed) => return failed(id, summary.error.unwrap_or("claude_error")),
        Some(Terminal::TooLarge) => return failed(id, "result_too_large"),
        Some(Terminal::Answer(answer)) => answer,
    };
    let clean = summary.broken.is_none() && summary.init.is_some() && done.exit_status == "0";
    if !clean {
        eprintln!(
            "Claude result withheld for {id}: {}, exit status {}",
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
