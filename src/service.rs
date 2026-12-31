//! Broker for the local Codex, Claude Code, and Antigravity accounts.
mod antigravity;
#[cfg(test)]
mod antigravity_tests;
mod claude;
#[cfg(test)]
mod claude_tests;
mod control;
mod jobs;
#[cfg(test)]
mod tests;
use crate::{
    Action, Event, Grant, Outcome, Phase, Request, Status, TurnEnd,
    broker::read_root_file,
    codex::{Client, InputEvidence, Session, input_evidence},
    gateway::{AgentKind, GatewayRequest, SubmitArgs},
    idempotency::{Receipt, Replay, Submission, TargetIdentity, replay},
    ipc::{CONNECTION_TIMEOUT, Envelope, Frame, read_frame, write_frame},
    progress::{Progress, Step},
    storage::{Acceptance, Committed, Worker},
};
use crate::{catalog as cat, gateway::Permissions, idempotency::Job};
mod config;
pub use config::{CodexConfig, Config, Providers, diagnose};
use serde_json::{Value, json};
use std::{
    collections::{HashMap, VecDeque},
    io,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    io::{AsyncReadExt, AsyncWrite},
    net::{UnixListener, UnixStream},
    sync::{Notify, Semaphore, mpsc},
    time::timeout,
};

struct Broker {
    cfg: Config,
    worker: Worker,
    active_targets: Mutex<HashMap<Target, VecDeque<Receipt>>>,
    changed: Notify,
    gate: tokio::sync::Mutex<()>,
    model_cache: tokio::sync::Mutex<Option<(u64, Value)>>,
    progress: Mutex<Progress>,
    claude: Option<crate::claude::Claude>,
    antigravity: Option<crate::antigravity::Antigravity>,
}

type Failure = &'static str;
/// Different providers may assign the same thread ID.
type Target = (String, String);

#[derive(Default)]
struct ApplyExtra {
    receipt: Option<Receipt>,
    thread: Option<crate::storage::AgentThread>,
    warning: Option<Option<String>>,
    update_thread_from_receipt: bool,
}

pub async fn run(config_path: PathBuf, local_socket: Option<PathBuf>) -> io::Result<()> {
    let cfg: Config = serde_json::from_slice(&read_root_file(&config_path)?)?;
    cfg.validate()?;
    if !cfg.active() || cfg.agent_uid != rustix::process::getuid().as_raw() {
        return Err(io::Error::other(
            "no enabled provider or incorrect runner UID",
        ));
    }
    for root in [&cfg.projects_root, &cfg.standalone_root] {
        let path = std::path::Path::new(root);
        if !path.is_dir() || path.canonicalize()? != path {
            return Err(io::Error::other("invalid workspace root"));
        }
    }
    cat::ROOTS
        .set((cfg.projects_root.clone(), cfg.standalone_root.clone()))
        .map_err(|_| io::Error::other("already initialized"))?;
    let socket_activated = local_socket.is_none();
    let (listener, admin) = match local_socket {
        Some(path) => (UnixListener::bind(path)?, None),
        None => {
            let (l, a) = crate::admin::listeners()?;
            (l, Some(a))
        }
    };
    let worker = Worker::start(cfg.database.clone())
        .await
        .map_err(|_| io::Error::other("cannot initialize broker database"))?;
    let mut hidden: Vec<PathBuf> = [Some(cfg.database.as_path()), cfg.database.parent()]
        .into_iter()
        .flatten()
        .chain(cfg.codex().ok().map(|c| c.socket_directory.as_path()))
        .map(PathBuf::from)
        .collect();
    if let Some(c) = &cfg.providers.claude {
        hidden.push(c.jobs.clone());
    }
    if let Some(a) = &cfg.providers.antigravity {
        hidden.push(a.jobs.clone());
    }
    let claude = cfg
        .providers
        .claude
        .clone()
        .filter(|c| c.enabled)
        .map(|c| crate::claude::Claude::new(c, cfg.agent_uid, hidden.clone()))
        .transpose()?;
    let antigravity = cfg
        .providers
        .antigravity
        .clone()
        .filter(|c| c.enabled)
        .map(|a| crate::antigravity::Antigravity::new(a, cfg.agent_uid, hidden))
        .transpose()?;
    let broker = Arc::new(Broker {
        cfg,
        claude,
        antigravity,
        worker,
        active_targets: Mutex::default(),
        changed: Notify::new(),
        gate: Default::default(),
        model_cache: Default::default(),
        progress: Mutex::new(Progress::new(
            handle().map_err(|_| io::Error::other("entropy unavailable"))?[..16].into(),
        )),
    });
    broker.restart().await.map_err(io::Error::other)?;
    let capacity = Arc::new(Semaphore::new(32));
    let admin_capacity = Arc::new(Semaphore::new(4));
    let mut idle_since = None;
    loop {
        let changed = broker.changed.notified();
        tokio::pin!(changed);
        changed.as_mut().enable();
        let no_clients =
            capacity.available_permits() == 32 && admin_capacity.available_permits() == 4;
        let no_tasks = broker
            .active_targets
            .lock()
            .expect("target lock")
            .is_empty();
        let quiescent = socket_activated
            && no_clients
            && no_tasks
            && broker
                .worker
                .call(|store| Ok(store.open_requests()?.is_empty()))
                .await
                .map_err(|_| io::Error::other("cannot check open broker requests"))?;
        let idle_deadline = if quiescent {
            let start = idle_since.get_or_insert_with(tokio::time::Instant::now);
            Some(*start + Duration::from_secs(300))
        } else {
            idle_since = None;
            None
        };
        let (mut stream, is_admin) = tokio::select! {
            accepted = async {match &admin {Some(l)=>l.accept().await,None=>std::future::pending().await}}=>{idle_since=None;(accepted?.0,true)},
            accepted = listener.accept() => { idle_since = None; (accepted?.0,false) },
            _ = changed => continue,
            _ = async {
                match idle_deadline {
                    Some(deadline) => tokio::time::sleep_until(deadline).await,
                    None => std::future::pending().await,
                }
            } => return Ok(()),
        };
        if !stream
            .peer_cred()
            .is_ok_and(|peer| peer.uid() == if is_admin { 0 } else { broker.cfg.gateway_uid })
        {
            continue;
        }
        let pool = if is_admin { &admin_capacity } else { &capacity };
        let Ok(permit) = pool.clone().try_acquire_owned() else {
            continue;
        };
        let broker = broker.clone();
        tokio::spawn(async move {
            let _ = timeout(CONNECTION_TIMEOUT, async {
                if is_admin {
                    let reply = reply(broker.control(read_frame(&mut stream).await?).await);
                    return write_frame(&mut stream, &reply).await;
                }
                let call: Envelope<GatewayRequest> = read_frame(&mut stream).await?;
                broker.exchange(stream, call).await
            })
            .await;
            drop(permit);
            broker.changed.notify_waiters();
        });
    }
}

fn reply(result: Result<Value, Failure>) -> Value {
    result.unwrap_or_else(|code| json!({"error":code}))
}

async fn send_frame(socket: &mut (impl AsyncWrite + Unpin), frame: &Frame) -> io::Result<()> {
    timeout(Duration::from_secs(10), write_frame(socket, frame))
        .await
        .map_err(|_| io::Error::from(io::ErrorKind::TimedOut))?
}

impl Broker {
    /// Serve one waiter. A lost or slow client only ends this waiter, never the job.
    async fn exchange(
        self: &Arc<Self>,
        stream: UnixStream,
        call: Envelope<GatewayRequest>,
    ) -> io::Result<()> {
        let (mut reader, mut writer) = stream.into_split();
        let (sink, mut progress) = mpsc::channel(8);
        let work = self.handle(call.request, call.stream.then_some(sink));
        tokio::pin!(work);
        loop {
            tokio::select! {
                biased;
                result = &mut work => {
                    return send_frame(&mut writer, &Frame::Final(reply(result))).await;
                }
                // The gateway sends nothing after its request, so this is a disconnect.
                _ = reader.read_u8() => return Ok(()),
                Some(entry) = progress.recv() => {
                    send_frame(&mut writer, &Frame::Progress(entry)).await?;
                }
            }
        }
    }

    fn step(&self, id: &str, step: Step) {
        self.progress
            .lock()
            .expect("progress lock")
            .push(id, step, now());
        self.changed.notify_waiters();
    }

    async fn restart(self: &Arc<Self>) -> Result<(), Failure> {
        let owner = self.cfg.owner.clone();
        let receipts = self
            .worker
            .call(move |store| {
                store.expire_contents(now())?;
                let mut receipts = Vec::new();
                for (id, saved) in store.open_requests()? {
                    if let Some(receipt) = store.receipt_by_request(&owner, &id)? {
                        receipts.push((
                            saved.state.phase == Phase::Accepted,
                            saved.state.dispatch_deadline,
                            receipt,
                        ));
                    }
                }
                receipts.sort_by_key(|(accepted, deadline, _)| (*accepted, *deadline));
                Ok(receipts)
            })
            .await
            .map_err(|_| "storage_error")?;
        // Leftover files cost space only, so they must not stop the broker.
        if let Err(code) = self.tidy_claude().await {
            eprintln!("Claude job directories not cleaned: {code}");
        }
        if let Err(code) = self.tidy_antigravity().await {
            eprintln!("Antigravity job directories not cleaned: {code}");
        }
        for (_, _, receipt) in receipts {
            // Leave unresolved jobs untouched until the original adapter is restored.
            let enabled = match AgentKind::from_provider(&receipt.target.provider) {
                Ok(AgentKind::Claude) => self.claude.is_some(),
                Ok(AgentKind::Antigravity) => self.antigravity.is_some(),
                Ok(AgentKind::Codex) => self.cfg.codex().is_ok(),
                Err(_) => false,
            };
            if enabled {
                self.start_work(receipt);
            } else {
                eprintln!(
                    "Unresolved request: restore the original provider and reconcile before reuse"
                );
            }
        }
        Ok(())
    }

    async fn cancel(&self, receipt: &Receipt) -> Result<(), Failure> {
        let id = &receipt.request_id;
        let state = self.state(id).await?;
        if matches!(
            state.status,
            Status::DeliveryUnknown | Status::OutcomeUnknown
        ) {
            return Err("uncertain_cancel_refused");
        }
        let agent = AgentKind::from_provider(&receipt.target.provider)?;
        match state.phase {
            Phase::Active => return Err("active_cancel_unsupported"),
            Phase::Terminal => return Ok(()),
            _ => {}
        }
        let committed = self
            .apply(
                id,
                Event::CancelRequested {
                    exclusive_interrupt_verified: false,
                },
                None,
            )
            .await?;
        if committed.request.state.phase == Phase::Dispatching {
            match agent {
                AgentKind::Claude => return self.cancel_claude(id).await,
                AgentKind::Antigravity => return self.cancel_antigravity(id).await,
                AgentKind::Codex => {}
            }
        }
        if committed
            .actions
            .iter()
            .any(|action| matches!(action, Action::DeleteQueue { .. }))
        {
            let client = Session::connect(
                &self.cfg.codex()?.socket_directory,
                &self.cfg.codex()?.binary,
                self.cfg.agent_uid,
            )
            .await
            .map_err(|_| "codex_unavailable")?;
            self.delete_queued(&client.client, receipt, committed.actions)
                .await?;
        }
        Ok(())
    }

    async fn delete_queued(
        &self,
        client: &Client,
        receipt: &Receipt,
        actions: Vec<Action>,
    ) -> Result<(), Failure> {
        let thread = &receipt.target.thread_id;
        let request_id = &receipt.request_id;
        for action in actions {
            let Action::DeleteQueue {
                queue_id,
                operation,
            } = action
            else {
                continue;
            };
            let queue = client
                .queue(thread)
                .await
                .map_err(|_| "queue_unavailable")?;
            let id = request_id.clone();
            let message = self
                .worker
                .call(move |store| store.payloads(&id))
                .await
                .map_err(|_| "storage_error")?
                .and_then(|payload| payload.message);
            if !queue.iter().any(|item| {
                item["id"].as_str() == Some(&queue_id)
                    && item["clientUserMessageId"].as_str() == Some(request_id)
                    && item["input"].as_array().is_some_and(|input| {
                        input.len() == 1
                            && input[0]["type"] == "text"
                            && input[0]["text"].as_str() == message.as_deref()
                    })
            }) {
                self.apply(request_id, Event::CancelRejected { operation }, None)
                    .await?;
                return Err("queue_item_changed_or_started");
            }
            let response = client
                .call(
                    "thread/queue/delete",
                    json!({
                        "threadId": thread, "queuedSubmissionId": queue_id,
                    }),
                )
                .await;
            let event = match response {
                Ok(value) if value["deleted"] == true => Event::QueueDeleted { operation },
                Ok(_) | Err(crate::codex::Error::Rpc(_)) => Event::CancelRejected { operation },
                Err(_) => Event::CancelTimeout { operation },
            };
            self.apply(request_id, event, None).await?;
        }
        Ok(())
    }

    async fn receipt(&self, id: &str) -> Result<Receipt, Failure> {
        let id = id.to_owned();
        let owner = self.cfg.owner.clone();
        self.worker
            .call(move |store| store.receipt_by_request(&owner, &id))
            .await
            .map_err(|_| "storage_error")?
            .ok_or("unknown_request")
    }

    fn start_work(self: &Arc<Self>, receipt: Receipt) {
        let target = (
            receipt.target.provider.clone(),
            receipt.target.thread_id.clone(),
        );
        let id = receipt.request_id.clone();
        let launch = {
            let mut targets = self.active_targets.lock().expect("target lock");
            if targets
                .values()
                .flatten()
                .any(|pending| pending.request_id == id)
            {
                return;
            }
            let queue = targets.entry(target.clone()).or_default();
            let launch = queue.is_empty();
            queue.push_back(receipt);
            launch
        };
        let expiry = self.clone();
        tokio::spawn(async move {
            if let Ok(state) = expiry.state(&id).await
                && state.phase == Phase::Accepted
            {
                tokio::time::sleep(Duration::from_secs(
                    state.dispatch_deadline.saturating_sub(now()),
                ))
                .await;
                if expiry
                    .state(&id)
                    .await
                    .is_ok_and(|state| state.phase == Phase::Accepted)
                {
                    let _ = expiry
                        .apply(&id, Event::DispatchDeadlineExpired, None)
                        .await;
                }
            }
        });
        if launch {
            let broker = self.clone();
            tokio::spawn(async move {
                broker.run_target(target).await;
            });
        }
    }

    async fn run_target(self: &Arc<Self>, target: Target) {
        loop {
            let receipt = self
                .active_targets
                .lock()
                .expect("target lock")
                .get(&target)
                .and_then(|queue| queue.front())
                .cloned();
            let Some(receipt) = receipt else {
                return;
            };
            let id = &receipt.request_id;
            let mut result = self.work(&receipt).await;
            // A lost acknowledgement or stream can be reconciled, never resubmitted.
            for delay in [1, 3, 10] {
                if result.is_ok()
                    || !self.state(id).await.is_ok_and(|s| {
                        matches!(s.phase, Phase::Queued | Phase::Active | Phase::Dispatching)
                    })
                {
                    break;
                }
                tokio::time::sleep(Duration::from_secs(delay)).await;
                let Ok(saved) = self.receipt(id).await else {
                    break;
                };
                result = self.work(&saved).await;
            }
            if result.is_err()
                && let Ok(state) = self.state(id).await
            {
                if state.phase == Phase::Accepted {
                    if let Err(code) = result {
                        let _ = self.record_error(id, code).await;
                    }
                } else if state.phase != Phase::Terminal {
                    let _ = self.apply(id, Event::NoMatch, None).await;
                }
            }
            let terminal = self
                .state(id)
                .await
                .is_ok_and(|state| state.phase == Phase::Terminal);
            let remaining = {
                let mut targets = self.active_targets.lock().expect("target lock");
                let queue = targets.get_mut(&target).expect("worker target");
                queue.pop_front();
                if terminal && !queue.is_empty() {
                    None
                } else {
                    targets.remove(&target)
                }
            };
            self.changed.notify_waiters();
            if let Some(remaining) = remaining {
                for request in remaining {
                    let _ = self
                        .apply(
                            &request.request_id,
                            Event::Blocked(crate::BlockReason::TargetNotReady),
                            None,
                        )
                        .await;
                }
                return;
            }
        }
    }

    async fn work(&self, receipt: &Receipt) -> Result<(), Failure> {
        let id = &receipt.request_id;
        let state = self.state(id).await?;
        if state.phase == Phase::Terminal {
            return Ok(());
        }
        if let Some(g) = receipt.job.as_ref().and_then(|j| j.generation)
            && self.generation(&receipt.target).await? != Some(g)
            && state.revocation == crate::Revocation::None
        {
            self.apply(id, Event::Revoke, None).await?;
            if state.phase == Phase::Accepted {
                return Ok(());
            }
        }
        match AgentKind::from_provider(&receipt.target.provider)? {
            AgentKind::Claude => return self.work_claude(id).await,
            AgentKind::Antigravity => return self.work_antigravity(id).await,
            AgentKind::Codex => {}
        }
        let mut session = Session::connect(
            &self.cfg.codex()?.socket_directory,
            &self.cfg.codex()?.binary,
            self.cfg.agent_uid,
        )
        .await
        .map_err(|_| "codex_unavailable")?;
        if state.phase != Phase::Accepted {
            self.reconstruct(&session.client, receipt, state).await?;
            let state = self.state(id).await?;
            if matches!(state.phase, Phase::Active | Phase::Queued) {
                let thread = &receipt.target.thread_id;
                let loaded =
                    cat::rpc(&session.client, "thread/read", json!({"threadId":thread})).await?;
                if loaded["thread"]["status"]["type"] == "notLoaded" {
                    return Err("target_not_ready");
                }
                resume(&session.client, thread).await?;
                self.reconstruct(&session.client, receipt, self.state(id).await?)
                    .await?;
                if self.state(id).await?.phase != Phase::Terminal {
                    return self.observe(&mut session, receipt).await;
                }
            }
            return Ok(());
        }
        let gate = self.gate.lock().await;
        let mut fresh = self.receipt(id).await?;
        if fresh.job.is_none() {
            return Err("legacy_target");
        }
        if self
            .apply(id, Event::RecheckAccepted, None)
            .await?
            .request
            .state
            .phase
            != Phase::Accepted
        {
            return Ok(());
        }
        let target = self.prepare(&session.client, &mut fresh).await?;
        let receipt = &fresh;
        self.apply(id, Event::SubscriptionReady, None).await?;
        let id_owned = id.clone();
        let message = self
            .worker
            .call(move |store| store.payloads(&id_owned))
            .await
            .map_err(|_| "storage_error")?
            .and_then(|p| p.message)
            .ok_or("missing_message")?;
        let reservation = self.apply(id, Event::ReserveDispatch, None).await?;
        if !reservation.actions.contains(&Action::SubmitMessage) {
            return Ok(());
        }
        drop(gate);
        let queue = match target.submit(id, &message).await {
            Ok(q) => q,
            Err(crate::codex::Error::Rpc(-32601)) => {
                self.apply(id, Event::DispatchRejected, None).await?;
                return Err("method_unsupported");
            }
            Err(_) => return Err("delivery_unknown"),
        };
        let queued = self.apply(id, Event::QueueConfirmed(queue), None).await?;
        self.delete_queued(&session.client, receipt, queued.actions)
            .await?;
        if self.state(id).await?.phase == Phase::Terminal {
            return Ok(());
        }
        self.observe(&mut session, receipt).await
    }

    async fn observe(&self, session: &mut Session, receipt: &Receipt) -> Result<(), Failure> {
        let mut turn = self.state(&receipt.request_id).await?.turn_id;
        let id = &receipt.request_id;
        let thread = &receipt.target.thread_id;
        let mut queued_check = tokio::time::Instant::now() + Duration::from_secs(120);
        loop {
            let change = self.changed.notified();
            tokio::pin!(change);
            change.as_mut().enable();
            let state = self.state(id).await?;
            if state.phase == Phase::Terminal {
                return Ok(());
            }
            let deadline = state
                .approvals
                .iter()
                .filter(|(_, a)| !a.resolved && !a.expired)
                .min_by_key(|(_, a)| a.deadline)
                .map(|(id, a)| (id.clone(), a.deadline));
            let event = tokio::select! {
                v=session.notifications.recv()=>v.ok_or("event_stream_closed")?,
                _=change=>continue,
                _=tokio::time::sleep_until(queued_check),if state.phase==Phase::Queued=>{
                    self.reconstruct(&session.client,receipt,state).await?;
                    let latest=self.state(id).await?;
                    if latest.phase==Phase::Queued{
                        self.apply(id,Event::Blocked(crate::BlockReason::PossiblePause),None).await?;
                    }
                    turn=latest.turn_id;
                    queued_check=tokio::time::Instant::now()+Duration::from_secs(600);
                    continue
                }
                _=async{if let Some((_,d))=&deadline{tokio::time::sleep(Duration::from_secs(d.saturating_sub(now()))).await}else{std::future::pending().await}}=>{
                    if let Some((key,_))=deadline{self.apply(id,Event::ApprovalDeadlineExpired{id:key},None).await?;}
                    continue
                }
            };
            let params = &event["params"];
            if params["threadId"].as_str() != Some(thread) {
                continue;
            }
            if turn.is_some()
                && params["turnId"].as_str() == turn.as_deref()
                && let Some(step) = codex_step(event["method"].as_str(), &params["item"])
            {
                self.step(id, step);
            }
            match event["method"].as_str() {
                Some("item/started") if params["item"]["type"] == "userMessage" => {
                    let native_turn = params["turnId"].as_str().ok_or("invalid_event")?;
                    if params["item"]["clientId"].as_str() == Some(id) {
                        if turn.as_deref().is_some_and(|known| known != native_turn) {
                            return Err("ambiguous_turn");
                        }
                        turn = Some(native_turn.to_owned());
                        self.apply(id, Event::TurnObserved(native_turn.into()), None)
                            .await?;
                    } else if turn.as_deref() == Some(native_turn) {
                        self.apply(
                            id,
                            Event::ForeignInput {
                                turn_id: native_turn.into(),
                            },
                            None,
                        )
                        .await?;
                    }
                }
                Some(
                    "item/commandExecution/requestApproval"
                    | "item/fileChange/requestApproval"
                    | "item/permissions/requestApproval"
                    | "item/tool/requestUserInput",
                ) if turn.is_some() && params["turnId"].as_str() == turn.as_deref() => {
                    if let (Some(request_id), Some(turn_id)) = (rpc_id(&event["id"]), &turn) {
                        self.apply(
                            id,
                            Event::ApprovalOpened {
                                id: crate::ApprovalId {
                                    daemon_generation: 0,
                                    request_id,
                                },
                                turn_id: turn_id.clone(),
                            },
                            None,
                        )
                        .await?;
                    }
                }
                Some("serverRequest/resolved") if turn.is_some() => {
                    if let Some(request_id) = rpc_id(&params["requestId"]) {
                        self.apply(
                            id,
                            Event::ApprovalResolved {
                                id: crate::ApprovalId {
                                    daemon_generation: 0,
                                    request_id,
                                },
                            },
                            None,
                        )
                        .await?;
                    }
                }
                Some("turn/completed")
                    if turn.is_some() && params["turn"]["id"].as_str() == turn.as_deref() =>
                {
                    return self.finish(&session.client, receipt, &params["turn"]).await;
                }
                _ => {}
            }
        }
    }

    async fn reconstruct(
        &self,
        client: &Client,
        receipt: &Receipt,
        state: Request,
    ) -> Result<(), Failure> {
        let thread = &receipt.target.thread_id;
        let id = &receipt.request_id;
        if state.turn_id.is_none() {
            let queue = client
                .queue(thread)
                .await
                .map_err(|_| "queue_unavailable")?;
            if let Some(item) = queue
                .iter()
                .find(|item| item["clientUserMessageId"].as_str() == Some(id))
            {
                let queue_id = item["id"].as_str().ok_or("queue_item_invalid")?;
                let queued = self
                    .apply(id, Event::QueueConfirmed(queue_id.into()), None)
                    .await?;
                return self.delete_queued(client, receipt, queued.actions).await;
            }
        }
        let turns = client
            .turns(thread)
            .await
            .map_err(|_| "history_unavailable")?;
        let turn = if let Some(turn_id) = state.turn_id {
            turns
                .iter()
                .find(|turn| turn["id"].as_str() == Some(&turn_id))
                .ok_or("turn_unknown")?
        } else {
            let mut found = None;
            for candidate in &turns {
                let candidate_id = candidate["id"].as_str().ok_or("turn_unknown")?;
                let items = client
                    .turn_items(thread, candidate_id)
                    .await
                    .map_err(|_| "items_unavailable")?;
                if items.iter().any(|item| {
                    item["type"] == "userMessage" && item["clientId"].as_str() == Some(id)
                }) && found.replace((candidate, candidate_id)).is_some()
                {
                    return Err("ambiguous_turn");
                }
            }
            let (matched, turn_id) = found.ok_or("delivery_unknown")?;
            self.apply(id, Event::TurnObserved(turn_id.into()), None)
                .await?;
            matched
        };
        if turn["status"] == "inProgress" {
            self.apply(
                id,
                Event::TurnObserved(turn["id"].as_str().ok_or("invalid_turn")?.to_owned()),
                None,
            )
            .await?;
            return Ok(());
        }
        self.finish(client, receipt, turn).await
    }

    async fn finish(
        &self,
        client: &Client,
        receipt: &Receipt,
        turn: &Value,
    ) -> Result<(), Failure> {
        let id = &receipt.request_id;
        let turn_id = turn["id"].as_str().ok_or("invalid_turn")?;
        let mut answer = None;
        let end = match turn["status"].as_str() {
            Some("failed") => TurnEnd::Failed,
            Some("interrupted") => TurnEnd::Interrupted {
                confirmed_cancel_operation: None,
            },
            Some("completed") => {
                let items = client
                    .turn_items(&receipt.target.thread_id, turn_id)
                    .await
                    .map_err(|_| "items_unavailable")?;
                match input_evidence(&items, id, true) {
                    InputEvidence::Exclusive => {
                        self.apply(
                            id,
                            Event::IntegrityConfirmed {
                                turn_id: turn_id.into(),
                            },
                            None,
                        )
                        .await?;
                        answer = final_answer(&items);
                    }
                    InputEvidence::Mixed => {
                        self.apply(
                            id,
                            Event::ForeignInput {
                                turn_id: turn_id.into(),
                            },
                            None,
                        )
                        .await?;
                    }
                    InputEvidence::Unknown => {}
                }
                TurnEnd::Completed {
                    result_complete: answer.is_some(),
                }
            }
            _ => return Err("invalid_turn"),
        };
        let state = self.state(id).await?;
        if state.outcome == Some(Outcome::Completed) && answer.is_some() {
            self.apply(
                id,
                Event::ResultRecovered {
                    turn_id: turn_id.into(),
                },
                answer,
            )
            .await?;
        } else {
            self.apply(
                id,
                Event::TurnEnded {
                    turn_id: turn_id.into(),
                    end,
                },
                answer,
            )
            .await?;
        }
        Ok(())
    }

    async fn state(&self, id: &str) -> Result<Request, Failure> {
        let id = id.to_owned();
        self.worker
            .call(move |store| store.request(&id))
            .await
            .map_err(|_| "storage_error")?
            .map(|saved| saved.state)
            .ok_or("unknown_request")
    }

    async fn apply(
        &self,
        id: &str,
        event: Event,
        result: Option<String>,
    ) -> Result<Committed, Failure> {
        self.apply_all(id, vec![event], result, None, None).await
    }

    async fn apply_all(
        &self,
        id: &str,
        events: Vec<Event>,
        result: Option<String>,
        receipt: Option<Receipt>,
        thread: Option<crate::storage::AgentThread>,
    ) -> Result<Committed, Failure> {
        self.apply_attached(
            id,
            events,
            result,
            ApplyExtra {
                receipt,
                thread,
                warning: None,
                update_thread_from_receipt: false,
            },
        )
        .await
    }

    async fn apply_attached(
        &self,
        id: &str,
        events: Vec<Event>,
        result: Option<String>,
        extra: ApplyExtra,
    ) -> Result<Committed, Failure> {
        let name = id.to_owned();
        let id = name.clone();
        let change = self
            .worker
            .call(move |store| {
                let current = store
                    .request(&id)?
                    .ok_or(crate::storage::Error::StaleVersion)?;
                store.apply_all(
                    &id,
                    current.version,
                    events,
                    now(),
                    result.as_deref(),
                    crate::storage::Attached {
                        receipt: extra.receipt.as_ref(),
                        thread: extra.thread.as_ref(),
                        warning: extra.warning.as_ref().map(|w| w.as_deref()),
                        update_thread_from_receipt: extra.update_thread_from_receipt,
                    },
                )
            })
            .await
            .map_err(|_| "storage_error")?;
        {
            let state = &change.request.state;
            let mut progress = self.progress.lock().expect("progress lock");
            if state.integrity == crate::Integrity::MixedInput
                || state.revocation != crate::Revocation::None
            {
                progress.close(&name);
            }
            if state.phase == Phase::Terminal {
                progress.end(&name, now());
            }
        }
        self.changed.notify_waiters();
        Ok(change)
    }
}

/// Only fixed labels leave the broker. Commands, paths and output stay inside.
fn codex_step(method: Option<&str>, item: &Value) -> Option<Step> {
    let kind = item["type"].as_str()?;
    match method? {
        "item/started" => Some(Step::Activity(match kind {
            "commandExecution" => "command",
            "fileChange" => "file_change",
            "mcpToolCall" | "dynamicToolCall" => "tool",
            "webSearch" => "web_search",
            "reasoning" => "reasoning",
            "plan" => "plan",
            _ => return None,
        })),
        "item/completed" if kind == "agentMessage" => {
            Some(Step::Text(item["text"].as_str()?.to_owned()))
        }
        _ => None,
    }
}

fn rpc_id(value: &Value) -> Option<crate::RpcId> {
    if let Some(number) = value.as_i64() {
        Some(crate::RpcId::Number(number))
    } else {
        value.as_str().map(|text| crate::RpcId::Text(text.into()))
    }
}

fn handle() -> Result<String, getrandom::Error> {
    let mut bytes = [0_u8; 32];
    getrandom::fill(&mut bytes)?;
    Ok(bytes.iter().map(|b| format!("{b:02x}")).collect())
}

fn final_answer(items: &[Value]) -> Option<String> {
    let mut finals = items
        .iter()
        .filter(|item| item["type"] == "agentMessage" && item["phase"] == "final_answer");
    let answer = finals.next()?.get("text")?.as_str()?;
    if finals.next().is_some() || answer.len() > 4 * 1024 * 1024 {
        return None;
    }
    Some(answer.to_owned())
}

fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |time| time.as_secs())
}

async fn resume(c: &Client, t: &str) -> Result<Value, Failure> {
    let v = cat::rpc(
        c,
        "thread/resume",
        json!({"threadId":t,"excludeTurns":true}),
    )
    .await?;
    if v["thread"]["id"] != t {
        return Err("unexpected_thread");
    }
    Ok(v)
}
