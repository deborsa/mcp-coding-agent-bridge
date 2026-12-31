use super::*;
const SHORT_WAIT: u64 = 45;
const LONG_WAIT: u64 = 3000;
/// Leaves room for a full result page within one IPC frame.
const PROGRESS_PAGE: usize = 48 * 1024;

#[derive(Default)]
pub(super) struct View {
    pub wait: u64,
    pub cursor: usize,
    /// Include buffered progress in the answer.
    pub progress: bool,
    /// Return early once progress after this position is visible.
    pub after: Option<String>,
    pub sink: Option<mpsc::Sender<Value>>,
}

impl Broker {
    async fn connect(&self) -> Result<Session, Failure> {
        Session::connect(
            &self.cfg.codex()?.socket_directory,
            &self.cfg.codex()?.binary,
            self.cfg.agent_uid,
        )
        .await
        .map_err(|_| "codex_unavailable")
    }
    pub(super) async fn handle(
        self: &Arc<Self>,
        request: GatewayRequest,
        sink: Option<mpsc::Sender<Value>>,
    ) -> Result<Value, Failure> {
        match request {
            GatewayRequest::Threads(a) => match a.agent {
                AgentKind::Claude => self.claude_threads(a).await,
                AgentKind::Antigravity => self.antigravity_threads(a).await,
                AgentKind::Codex => cat::threads(&self.connect().await?.client, a).await,
            },
            GatewayRequest::Projects(a) => match a.agent {
                AgentKind::Claude => self.claude_projects(a),
                AgentKind::Antigravity => self.antigravity_projects(a).await,
                AgentKind::Codex => cat::search(&self.connect().await?.client, a).await,
            },
            GatewayRequest::Models(a) => match a.agent {
                AgentKind::Claude => self.claude_models().await,
                AgentKind::Antigravity => self.antigravity_models().await,
                AgentKind::Codex => self.models(&self.connect().await?.client, false).await,
            },
            GatewayRequest::Submit(a) => {
                let wait = !a.r#async;
                let broker = self.clone();
                // Detached, so a disconnect cannot separate acceptance from the start.
                let id = tokio::spawn(async move {
                    let r = broker.accept(a).await?;
                    let id = r.request_id.clone();
                    if broker.state(&id).await?.phase != Phase::Terminal {
                        broker.start_work(r)
                    }
                    Ok::<_, Failure>(id)
                })
                .await
                .map_err(|_| "internal_error")??;
                let wait = match (wait, self.cfg.long_wait && sink.is_some()) {
                    (false, _) => 0,
                    (true, false) => SHORT_WAIT,
                    (true, true) => LONG_WAIT,
                };
                self.view(
                    id,
                    View {
                        wait,
                        sink,
                        ..Default::default()
                    },
                )
                .await
            }
            GatewayRequest::Result(a) => {
                let wait = a.wait_seconds.unwrap_or(0);
                if wait > SHORT_WAIT {
                    return Err("invalid_wait");
                }
                let owner = self.cfg.owner.clone();
                let id = match (a.request_id, a.idempotency_key) {
                    (Some(id), None) => id,
                    (None, Some(k)) => {
                        self.worker
                            .call(move |s| s.receipt(&owner, &k))
                            .await
                            .map_err(|_| "storage_error")?
                            .ok_or("unknown_request")?
                            .request_id
                    }
                    _ => return Err("provide_one_identifier"),
                };
                let r = self.receipt(&id).await?;
                let state = self.state(&id).await?;
                if matches!(
                    state.phase,
                    Phase::Active | Phase::Queued | Phase::Dispatching
                ) {
                    self.start_work(r)
                }
                self.view(
                    id,
                    View {
                        wait,
                        cursor: a.cursor.unwrap_or(0),
                        progress: true,
                        after: a.progress_cursor,
                        sink,
                    },
                )
                .await
            }
            GatewayRequest::Cancel(a) => {
                let _g = self.gate.lock().await;
                let r = self.receipt(&a.request_id).await?;
                self.cancel(&r).await?;
                self.view(a.request_id, View::default()).await
            }
        }
    }
    async fn payload(&self, id: &str) -> Result<crate::storage::Payloads, Failure> {
        let id = id.to_string();
        self.worker
            .call(move |s| s.payloads(&id))
            .await
            .map_err(|_| "storage_error")?
            .ok_or("unknown_request")
    }
    pub(super) async fn view(&self, id: String, options: View) -> Result<Value, Failure> {
        let View {
            wait,
            cursor,
            progress,
            after,
            sink,
        } = options;
        let end = tokio::time::Instant::now() + Duration::from_secs(wait);
        let mut streamed: Option<String> = None;
        loop {
            let notify = self.changed.notified();
            tokio::pin!(notify);
            notify.as_mut().enable();
            let r = self.receipt(&id).await?;
            let s = self.state(&id).await?;
            let j = r.job.as_ref();
            let mut out =
                json!({"request_id":id,"agent":AgentKind::from_provider(&r.target.provider)?});
            if !r.target.thread_id.starts_with("new-") {
                out["thread_id"] = json!(r.target.thread_id)
            }
            if let Some(warning) = j.and_then(|j| j.warning.as_ref()) {
                out["warning"] = json!(warning)
            }
            if j.is_some_and(|j| j.changed) {
                out["settings_changed"] = json!(true)
            }
            let mut status = match s.status {
                Status::Pending | Status::Subscribing => "accepted",
                Status::Submitting => "dispatching",
                Status::Queued => "queued",
                Status::Blocked(_) => "blocked",
                Status::Running => "running",
                Status::WaitingApproval => "waiting_approval",
                Status::ApprovalExpired => "approval_expired",
                Status::Reconciling => "reconciling",
                Status::DeliveryUnknown => "delivery_unknown",
                Status::OutcomeUnknown => "outcome_unknown",
                Status::Finished => "finished",
            };
            if let Some(o) = s.outcome {
                status = match o {
                    Outcome::Cancelled => "cancelled",
                    Outcome::Failed => "failed",
                    Outcome::Completed => "completed",
                    Outcome::Interrupted => "interrupted",
                    Outcome::Lost => "lost",
                    Outcome::Closed => "closed",
                }
            }
            out["status"] = json!(status);
            if s.revocation != crate::Revocation::None
                || j.is_none()
                || if let Some(g) = j.and_then(|v| v.generation) {
                    self.generation(&r.target).await? != Some(g)
                } else {
                    false
                }
            {
                out["reason"] = json!("revoked");
                out["disclosure"] = json!("withheld");
                return Ok(out);
            }
            let allowed = match s.phase {
                Phase::Active => true,
                Phase::Terminal => {
                    crate::disclosure(&s, true, Grant::Current(s.grant_generation), now())
                        == crate::Disclosure::Allowed
                }
                _ => false,
            };
            let text = self.cfg.progress_text && allowed;
            let page = |from: Option<&str>| {
                self.progress
                    .lock()
                    .expect("progress lock")
                    .page(&id, from, text, PROGRESS_PAGE)
            };
            if let Some(sink) = &sink
                && s.phase != Phase::Terminal
            {
                let next = page(streamed.as_deref());
                // A full queue drops this page. The final answer never waits for it.
                if !next.entries.is_empty() {
                    let _ = sink.try_send(json!({"request_id":id,"entries":next.entries}));
                }
                streamed = Some(next.cursor);
            }
            let mut news = false;
            if progress {
                let next = page(after.as_deref());
                news = after.is_some() && (next.reset || !next.entries.is_empty());
                if !next.entries.is_empty() {
                    out["progress"] = json!(next.entries);
                }
                if next.reset {
                    out["progress_reset"] = json!(true);
                }
                out["progress_cursor"] = json!(next.cursor);
            }
            if s.phase == Phase::Terminal {
                if let Some(reason) = &s.reason {
                    out["reason"] = json!(reason)
                }
                match crate::disclosure(&s, true, Grant::Current(s.grant_generation), now()) {
                    crate::Disclosure::Allowed => {
                        let answer = self
                            .payload(&id)
                            .await?
                            .result
                            .ok_or("result_unavailable")?;
                        if self.state(&id).await? != s
                            || if let Some(g) = j.and_then(|v| v.generation) {
                                self.generation(&r.target).await? != Some(g)
                            } else {
                                false
                            }
                        {
                            return Err("state_changed");
                        }
                        let text = answer.get(cursor..).ok_or("invalid_cursor")?;
                        let part: String = text.chars().take(24000).collect();
                        if cursor + part.len() < answer.len() {
                            out["cursor"] = json!(cursor + part.len())
                        }
                        out["result"] = json!(part)
                    }
                    crate::Disclosure::ContentExpired => out["error"] = json!("content_expired"),
                    crate::Disclosure::AdditionalInputDetected => {
                        out["disclosure"] = json!("withheld");
                        out["reason"] = json!("mixed_input")
                    }
                    crate::Disclosure::IntegrityVerificationIncomplete
                    | crate::Disclosure::ResultIncomplete => {
                        // Codex can still be reconciled from its history; unit-based agents cannot.
                        let codex = matches!(
                            AgentKind::from_provider(&r.target.provider)?,
                            AgentKind::Codex
                        );
                        out["disclosure"] = json!(if codex { "pending" } else { "withheld" });
                        out["reason"] = json!("integrity_verification_incomplete")
                    }
                    _ => {
                        out["disclosure"] = json!("withheld");
                        out["disclosure_reason"] = json!("no_result")
                    }
                }
                return Ok(out);
            }
            if let Some(d) = j.and_then(|v| v.confirmation_until) {
                out["status"] = json!("waiting_confirmation");
                out["expires_in"] = json!(d.saturating_sub(now()));
                out["command"] = json!(format!("sudo agent-bridge admin approvals approve {id}"));
                out["message"] =
                    json!("Local approval required. Full access persists until revoked.");
                return Ok(out);
            }
            if let Status::Blocked(crate::BlockReason::PossiblePause) = s.status {
                out["reason"] = json!("possible_pause")
            }
            if matches!(
                s.status,
                Status::Blocked(_)
                    | Status::WaitingApproval
                    | Status::ApprovalExpired
                    | Status::DeliveryUnknown
                    | Status::OutcomeUnknown
            ) {
                if let Some(e) = j.and_then(|v| v.error.as_ref()) {
                    out["reason"] = json!(e)
                }
                return Ok(out);
            }
            if news || tokio::time::Instant::now() >= end {
                if wait > 0 && !news {
                    out["hint"] = json!(
                        "Job still running. Call agent_result with the original idempotency_key and wait_seconds."
                    )
                }
                return Ok(out);
            }
            let _ = tokio::time::timeout_at(end, notify).await;
        }
    }
    pub(super) async fn record_error(
        self: &Arc<Self>,
        id: &str,
        code: Failure,
    ) -> Result<(), Failure> {
        let _g = self.gate.lock().await;
        let mut r = self.receipt(id).await?;
        if let Some(j) = r.job.as_mut() {
            if code == "waiting_confirmation" {
                let Some(deadline) = j.confirmation_until else {
                    return Ok(());
                };
                let b = self.clone();
                let id = id.to_owned();
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_secs(deadline.saturating_sub(now()))).await;
                    let _g = b.gate.lock().await;
                    if let Ok(r) = b.receipt(&id).await
                        && r.job
                            .as_ref()
                            .is_some_and(|j| j.confirmation_until == Some(deadline))
                    {
                        let _ = b.cancel(&r).await;
                    }
                });
            }
            j.error = Some(code.into());
            self.save(&r).await?;
        }
        let event = match code {
            "waiting_confirmation"
            | "foreign_queue"
            | "codex_unavailable"
            | "queue_unavailable"
            | "thread_creation_unknown"
            | "settings_unknown" => Event::Blocked(crate::BlockReason::TargetNotReady),
            "confirmation_expired" => Event::CancelRequested {
                exclusive_interrupt_verified: false,
            },
            _ => Event::Reject(code.into()),
        };
        self.apply(id, event, None).await?;
        Ok(())
    }
    pub(super) async fn control(self: &Arc<Self>, args: Vec<String>) -> Result<Value, Failure> {
        let _g = self.gate.lock().await;
        let a = args.iter().map(String::as_str).collect::<Vec<_>>();
        match a.as_slice() {
            [kind @ ("approvals" | "requests"), "list"] => {
                let open = self
                    .worker
                    .call(|s| s.open_requests())
                    .await
                    .map_err(|_| "storage_error")?;
                let mut rows = vec![];
                for (id, s) in open {
                    let r = self.receipt(&id).await?;
                    let pending = r.job.is_some_and(|j| j.confirmation_until.is_some());
                    if *kind == "requests" || pending {
                        let status = if pending {
                            json!("waiting_confirmation")
                        } else {
                            json!(s.state.status)
                        };
                        rows.push(json!({"id":id,"agent":AgentKind::from_provider(&r.target.provider)?,"thread":r.target.thread_id,"status":status}));
                    }
                }
                Ok(json!({"requests":rows}))
            }
            ["grants", "list"] => self.list_grants().await,
            ["grants", "revoke", thread] => self.revoke_grant(None, thread).await,
            [
                "grants",
                "revoke",
                "--agent",
                agent @ ("codex" | "claude" | "antigravity"),
                thread,
            ] => {
                let agent = match *agent {
                    "codex" => AgentKind::Codex,
                    "claude" => AgentKind::Claude,
                    _ => AgentKind::Antigravity,
                };
                self.revoke_grant(Some(agent), thread).await
            }
            ["approvals" | "requests", "show", id] => {
                let r = self.receipt(id).await?;
                let s = self.state(id).await?;
                if s.content_deadline.is_some_and(|d| d <= now()) {
                    return Err("content_expired");
                }
                Ok(
                    json!({"thread":r.target.thread_id,"state":s.status,"job":r.job,
                    "message":self.payload(id).await?.message}),
                )
            }
            ["approvals", action, id] => self.decide(action, id).await,
            ["requests", "reconcile", id] => {
                let r = self.receipt(id).await?;
                let s = self.state(id).await?;
                if s.phase == Phase::Terminal {
                    if s.outcome != Some(Outcome::Completed)
                        || s.content_deadline.is_some_and(|d| d <= now())
                    {
                        return Err("not_recoverable");
                    }
                    // Finished unit-based turns leave nothing behind to recover from.
                    if matches!(
                        AgentKind::from_provider(&r.target.provider)?,
                        AgentKind::Claude | AgentKind::Antigravity
                    ) {
                        return Err("not_recoverable");
                    }
                    self.reconstruct(&self.connect().await?.client, &r, s)
                        .await?
                } else {
                    self.start_work(r)
                }
                Ok(json!({"request_id":id}))
            }
            ["requests", "stop", id] => {
                let r = self.receipt(id).await?;
                let agent = AgentKind::from_provider(&r.target.provider)?;
                if !matches!(agent, AgentKind::Claude | AgentKind::Antigravity) {
                    return Err("stop_unsupported");
                }
                if self.state(id).await?.phase != Phase::Active {
                    return Err("not_running");
                }
                match agent {
                    AgentKind::Claude => self.stop_claude(id).await?,
                    AgentKind::Antigravity => self.stop_antigravity(id).await?,
                    AgentKind::Codex => unreachable!(),
                }
                Ok(json!({"request_id":id}))
            }
            ["requests", op, id, "--reason", reason] if !reason.trim().is_empty() => {
                let r = self.receipt(id).await?;
                match AgentKind::from_provider(&r.target.provider)? {
                    AgentKind::Claude => self.require_stopped(id).await?,
                    AgentKind::Antigravity => self.require_stopped_antigravity(id).await?,
                    AgentKind::Codex => {}
                }
                let event = match *op {
                    "mark-lost" => Event::MarkLost {
                        reason: reason.to_string(),
                    },
                    "close" => Event::Close {
                        reason: reason.to_string(),
                    },
                    _ => return Err("invalid_command"),
                };
                let result = self.apply(id, event, None).await?;
                if result.request.state.phase != Phase::Terminal {
                    return Err("not_uncertain");
                }
                Ok(json!({"outcome":result.request.state.outcome}))
            }
            _ => Err("invalid_command"),
        }
    }

    async fn list_grants(&self) -> Result<Value, Failure> {
        let owner = self.cfg.owner.clone();
        self.worker
            .call(move |s| {
                let mut q = s.0.prepare(
                    "SELECT thread,generation,approved,automatic,provider FROM thread_grants
                WHERE owner=? AND revoked IS NULL",
                )?;
                let rows = q
                    .query_map([owner], |row| {
                        let thread = row.get::<_, String>(0)?;
                        let generation = row.get::<_, u64>(1)?;
                        let approved = row.get::<_, u64>(2)?;
                        let automatic=row.get::<_,bool>(3)?; let agent=AgentKind::from_provider(&row.get::<_,String>(4)?).map_err(|_|rusqlite::Error::InvalidQuery)?; Ok(json!({"agent":agent,"thread_id":thread,"generation":generation,"approved":approved,"automatic":automatic}))
                    })?
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(json!({"grants":rows}))
            })
            .await
            .map_err(|_| "storage_error")
    }

    async fn revoke_grant(
        self: &Arc<Self>,
        agent: Option<AgentKind>,
        thread: &str,
    ) -> Result<Value, Failure> {
        let owner = self.cfg.owner.clone();
        let t = thread.to_owned();
        let provider = match agent {
            Some(agent) => agent.provider().to_owned(),
            None => {
                let args = (owner.clone(), t.clone());
                let mut found = self
                    .worker
                    .call(move |s| {
                        let mut q = s.0.prepare(
                            "SELECT provider FROM thread_grants
                             WHERE owner=? AND thread=? AND revoked IS NULL",
                        )?;
                        let rows = q.query_map(args, |r| r.get::<_, String>(0))?;
                        Ok(rows.collect::<Result<Vec<_>, _>>()?)
                    })
                    .await
                    .map_err(|_| "storage_error")?;
                if found.len() > 1 {
                    return Err("ambiguous_agent");
                }
                found.pop().ok_or("unknown_grant")?
            }
        };
        let ids=self.worker.call(move|s|{
            let tx=s.0.transaction()?;
            let ids=tx.prepare("SELECT request_id FROM requests WHERE owner_id=?1
                AND json_extract(receipt,'$.target.thread_id')=?2
                AND json_extract(receipt,'$.target.provider')=?3
                AND json_extract(receipt,'$.job.generation')=(
                    SELECT generation FROM thread_grants WHERE owner=?1 AND thread=?2 AND provider=?3 AND revoked IS NULL
                )")?.query_map([&owner,&t,&provider],|r|r.get::<_,String>(0))?.collect::<Result<Vec<_>,_>>()?;
            let n=tx.execute("UPDATE thread_grants SET revoked=?
                WHERE owner=? AND thread=? AND provider=? AND revoked IS NULL",(now(),owner,t,provider))?;
            tx.commit()?;
            Ok((n!=0).then_some(ids))
        }).await.map_err(|_|"storage_error")?.ok_or("unknown_grant")?;
        let mut pending = false;
        for id in ids {
            let change = self.apply(&id, Event::Revoke, None).await?;
            if change.request.state.phase == Phase::Terminal {
                continue;
            }
            let r = self.receipt(&id).await?;
            if change
                .actions
                .iter()
                .any(|a| matches!(a, Action::DeleteQueue { .. }))
            {
                match self.connect().await {
                    Ok(s) => {
                        pending |= self
                            .delete_queued(&s.client, &r, change.actions)
                            .await
                            .is_err()
                    }
                    Err(_) => pending = true,
                }
            }
            self.start_work(r)
        }
        Ok(json!({"revoked":thread,"cleanup_pending":pending}))
    }

    async fn decide(self: &Arc<Self>, action: &str, id: &str) -> Result<Value, Failure> {
        let mut r = self.receipt(id).await?;
        let s = self.state(id).await?;
        let j = r.job.as_mut().ok_or("unknown_request")?;
        if s.phase != Phase::Accepted
            || now() >= s.dispatch_deadline
            || j.confirmation_until.is_none_or(|d| now() >= d)
            || j.profile != Some(Permissions::FullAccess)
        {
            return Err("confirmation_not_pending");
        }
        match action {
            "reject" => self.cancel(&r).await?,
            "approve" => {
                j.approved = true;
                j.confirmation_until = None;
                j.error = None;
                if r.target.thread_id.starts_with("new-") {
                    self.save(&r).await?
                } else {
                    self.grant(&mut r, false).await?
                }
                self.start_work(r)
            }
            _ => return Err("invalid_command"),
        }
        Ok(json!({"decision":action}))
    }
}
