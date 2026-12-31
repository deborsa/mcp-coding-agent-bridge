use crate::idempotency::{Receipt, Replay, Submission, replay};
use crate::{Action, Event, Integrity, Outcome, Phase, Request, Timestamp, transition};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use serde::{Deserialize, Serialize};
use std::{path::PathBuf, time::Duration};
use tokio::sync::{mpsc, oneshot};

#[derive(Debug)]
pub enum Error {
    Sql(rusqlite::Error),
    Json(serde_json::Error),
    UnsupportedSchema(i64),
    StaleVersion,
    InvalidAcceptance,
    WorkerUnavailable,
    Busy,
}

impl From<rusqlite::Error> for Error {
    fn from(value: rusqlite::Error) -> Self {
        Self::Sql(value)
    }
}

impl From<serde_json::Error> for Error {
    fn from(value: serde_json::Error) -> Self {
        Self::Json(value)
    }
}

pub struct Store(pub(crate) Connection);

#[derive(Debug, PartialEq, Eq)]
pub struct Payloads {
    pub message: Option<String>,
    pub result: Option<String>,
}

#[derive(Debug)]
pub struct SavedRequest {
    pub state: Request,
    pub version: u64,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Acceptance {
    Inserted,
    Existing(String),
    Conflict,
    TargetBlocked,
    QuotaExceeded,
}

#[derive(Debug)]
pub struct Committed {
    pub request: SavedRequest,
    pub actions: Vec<Action>,
}

/// Effective settings of a unit-based agent thread (Claude or Antigravity).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AgentThread {
    pub owner: String,
    pub provider: String,
    pub thread: String,
    pub cwd: String,
    pub model: Option<String>,
    pub effort: Option<String>,
    pub profile: String,
}

/// Outcome of atomically binding an Antigravity `conversation_id` to a new-thread request.
#[derive(Clone, Debug)]
pub enum BindOutcome {
    Bound(Box<Receipt>),
    Conflict,
}

/// Rows written in the same transaction as a state change.
#[derive(Default)]
pub struct Attached<'a> {
    /// Overwrites the stored receipt verbatim (used by Claude's `launch`).
    pub receipt: Option<&'a Receipt>,
    /// Upserts `agent_threads` directly (used by Claude's `settle`).
    pub thread: Option<&'a AgentThread>,
    /// Patches `job.warning` on the freshly loaded receipt inside the transaction,
    /// preserving any fields rebound concurrently (used by Antigravity's `settle`).
    pub warning: Option<Option<&'a str>>,
    /// Upserts `agent_threads` from the freshly loaded receipt inside the transaction.
    pub update_thread_from_receipt: bool,
}

#[derive(Serialize, Deserialize)]
struct PersistedState {
    request: Request,
    // JSON object keys cannot represent typed JSON-RPC IDs.
    approvals: Vec<(crate::ApprovalId, crate::Approval)>,
}

fn encode_state(mut request: Request) -> Result<String, Error> {
    let approvals = std::mem::take(&mut request.approvals).into_iter().collect();
    Ok(serde_json::to_string(&PersistedState {
        request,
        approvals,
    })?)
}

fn decode_state(encoded: &str) -> Result<Request, Error> {
    let mut state: PersistedState = serde_json::from_str(encoded)?;
    state.request.approvals = state.approvals.into_iter().collect();
    Ok(state.request)
}

impl Store {
    pub fn open(path: PathBuf) -> Result<Self, Error> {
        let mut connection = Connection::open(path)?;
        connection.busy_timeout(Duration::from_secs(2))?;
        connection.pragma_update(None, "foreign_keys", true)?;
        connection.pragma_update(None, "journal_mode", "WAL")?;
        connection.pragma_update(None, "synchronous", "FULL")?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        match transaction.pragma_query_value(None, "user_version", |row| row.get::<_, i64>(0))? {
            0 => transaction.execute_batch(include_str!("../migrations/001.sql"))?,
            1..=6 => {}
            version => return Err(Error::UnsupportedSchema(version)),
        }
        if transaction.pragma_query_value(None, "user_version", |r| r.get::<_, i64>(0))? == 1 {
            transaction.execute_batch(include_str!("../migrations/002.sql"))?;
        }
        if transaction.pragma_query_value(None, "user_version", |r| r.get::<_, i64>(0))? == 2 {
            transaction.execute_batch(include_str!("../migrations/003.sql"))?;
        }
        if transaction.pragma_query_value(None, "user_version", |r| r.get::<_, i64>(0))? == 3 {
            transaction.execute_batch(include_str!("../migrations/004.sql"))?;
        }
        if transaction.pragma_query_value(None, "user_version", |r| r.get::<_, i64>(0))? == 4 {
            transaction.execute_batch(include_str!("../migrations/005.sql"))?;
        }
        if transaction.pragma_query_value(None, "user_version", |row| row.get::<_, i64>(0))? == 5 {
            transaction.execute_batch(include_str!("../migrations/006.sql"))?;
        }
        transaction.commit()?;
        Ok(Self(connection))
    }

    /// Validate and insert atomically. The caller can query replay first to avoid resolving
    /// a changed or revoked target. This transaction repeats the check for concurrent calls.
    pub fn accept(
        &mut self,
        receipt: &Receipt,
        input: &Submission<'_>,
        state: Request,
    ) -> Result<Acceptance, Error> {
        if state.phase != Phase::Accepted
            || state.dispatch_reserved
            || receipt.target.requested_alias != input.alias
            || replay(
                Some(receipt),
                &receipt.owner_id,
                &receipt.idempotency_key,
                input,
            ) != Replay::Existing(receipt.request_id.as_str())
        {
            return Err(Error::InvalidAcceptance);
        }
        let txn = self
            .0
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let existing = load_receipt(&txn, &receipt.owner_id, &receipt.idempotency_key)?;
        let decision = match replay(
            existing.as_ref(),
            &receipt.owner_id,
            &receipt.idempotency_key,
            input,
        ) {
            Replay::New => {
                if let Some(rejection) = check_quota(&txn, &receipt.target)? {
                    return Ok(rejection);
                }
                txn.execute(
                    "INSERT INTO requests (request_id, owner_id, idempotency_key, receipt, state, message) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                    params![receipt.request_id, receipt.owner_id, receipt.idempotency_key, serde_json::to_string(receipt)?, encode_state(state)?, input.message],
                )?;
                Acceptance::Inserted
            }
            Replay::Existing(id) => Acceptance::Existing(id.into()),
            Replay::Conflict => Acceptance::Conflict,
        };
        txn.commit()?;
        Ok(decision)
    }

    pub fn receipt(&self, owner: &str, key: &str) -> Result<Option<Receipt>, Error> {
        load_receipt(&self.0, owner, key)
    }

    pub fn receipt_by_request(&self, owner: &str, id: &str) -> Result<Option<Receipt>, Error> {
        let raw: Option<String> = self
            .0
            .query_row(
                "SELECT receipt FROM requests WHERE owner_id = ? AND request_id = ?",
                [owner, id],
                |row| row.get(0),
            )
            .optional()?;
        raw.map(|raw| serde_json::from_str(&raw).map_err(Error::from))
            .transpose()
    }

    pub fn request(&self, id: &str) -> Result<Option<SavedRequest>, Error> {
        load_request(&self.0, id)
    }

    pub fn open_requests(&self) -> Result<Vec<(String, SavedRequest)>, Error> {
        let mut statement = self.0.prepare("SELECT request_id, state, version FROM requests WHERE terminal = 0 ORDER BY request_id")?;
        let rows = statement.query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, u64>(2)?,
            ))
        })?;
        rows.map(|row| {
            let (id, state, version) = row?;
            Ok((
                id,
                SavedRequest {
                    state: decode_state(&state)?,
                    version,
                },
            ))
        })
        .collect()
    }

    /// Payloads are internal to the broker. Gate every result read with `disclosure`.
    pub fn payloads(&self, id: &str) -> Result<Option<Payloads>, Error> {
        Ok(self
            .0
            .query_row(
                "SELECT message, result FROM requests WHERE request_id = ?",
                [id],
                |row| {
                    Ok(Payloads {
                        message: row.get(0)?,
                        result: row.get(1)?,
                    })
                },
            )
            .optional()?)
    }

    pub fn apply(
        &mut self,
        id: &str,
        version: u64,
        event: Event,
        now: Timestamp,
        result: Option<&str>,
    ) -> Result<Committed, Error> {
        self.apply_all(id, version, vec![event], now, result, Attached::default())
    }

    /// Apply events in order as one transaction, together with the attached rows.
    pub fn apply_all(
        &mut self,
        id: &str,
        version: u64,
        events: Vec<Event>,
        now: Timestamp,
        result: Option<&str>,
        attached: Attached<'_>,
    ) -> Result<Committed, Error> {
        let txn = self
            .0
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let previous = load_request(&txn, id)?
            .filter(|saved| saved.version == version)
            .ok_or(Error::StaleVersion)?;
        let write_result = events.iter().any(|event| {
            matches!(
                event,
                Event::TurnEnded {
                    end: crate::TurnEnd::Completed {
                        result_complete: true
                    },
                    ..
                } | Event::ResultRecovered { .. }
            )
        }) && result.is_some()
            && !previous.state.result_complete;
        let mut state = previous.state;
        let mut actions = Vec::new();
        for event in events {
            let (next, more) = transition(state, event, now);
            state = next;
            actions.extend(more);
        }
        let purge = state.integrity == Integrity::MixedInput
            || state
                .content_deadline
                .is_some_and(|deadline| now >= deadline);
        let result = if write_result
            && !purge
            && state.outcome == Some(Outcome::Completed)
            && state.result_complete
        {
            result
        } else {
            None
        };
        if state.result_complete && result.is_none() && !purge {
            let stored: Option<String> = txn.query_row(
                "SELECT result FROM requests WHERE request_id = ?",
                [id],
                |row| row.get(0),
            )?;
            if stored.is_none() {
                return Err(Error::InvalidAcceptance);
            }
        }
        txn.execute(
            "UPDATE requests SET state = ?2, version = version + 1, terminal = ?3,
                content_deadline = ?4, result = CASE WHEN ?5 THEN NULL ELSE COALESCE(?6, result) END
             WHERE request_id = ?1",
            params![
                id,
                encode_state(state.clone())?,
                state.phase == Phase::Terminal,
                state.content_deadline,
                purge,
                result
            ],
        )?;
        if let Some(receipt) = attached.receipt
            && txn.execute(
                "UPDATE requests SET receipt=? WHERE request_id=? AND request_id=? AND owner_id=?",
                params![
                    serde_json::to_string(receipt)?,
                    id,
                    receipt.request_id,
                    receipt.owner_id
                ],
            )? != 1
        {
            return Err(Error::InvalidAcceptance);
        }
        if let Some(t) = attached.thread {
            upsert_agent_thread(&txn, t, now)?;
        }
        if attached.receipt.is_none()
            && (attached.warning.is_some() || attached.update_thread_from_receipt)
        {
            let raw: Option<String> = txn
                .query_row(
                    "SELECT receipt FROM requests WHERE request_id = ?",
                    [id],
                    |row| row.get(0),
                )
                .optional()?;
            let mut fresh: Receipt = serde_json::from_str(&raw.ok_or(Error::InvalidAcceptance)?)?;
            if let Some(warning) = attached.warning {
                if let Some(job) = fresh.job.as_mut() {
                    job.warning = warning.map(String::from);
                }
                if txn.execute(
                    "UPDATE requests SET receipt=? WHERE request_id=? AND owner_id=?",
                    params![
                        serde_json::to_string(&fresh)?,
                        fresh.request_id,
                        fresh.owner_id
                    ],
                )? != 1
                {
                    return Err(Error::InvalidAcceptance);
                }
            }
            if attached.update_thread_from_receipt
                && let Some(job) = &fresh.job
                && let (Some(cwd), Some(profile)) = (&job.cwd, job.profile)
                && !fresh.target.thread_id.starts_with("new-")
            {
                let profile = serde_json::to_value(profile)?
                    .as_str()
                    .ok_or(Error::InvalidAcceptance)?
                    .to_owned();
                upsert_agent_thread(
                    &txn,
                    &AgentThread {
                        owner: fresh.owner_id,
                        provider: fresh.target.provider,
                        thread: fresh.target.thread_id,
                        cwd: cwd.clone(),
                        model: job.model.clone(),
                        effort: job.start_effort.clone(),
                        profile,
                    },
                    now,
                )?;
            }
        }
        txn.commit()?;
        Ok(Committed {
            request: SavedRequest {
                state,
                version: version + 1,
            },
            actions,
        })
    }

    pub fn agent_thread(
        &self,
        owner: &str,
        provider: &str,
        thread: &str,
    ) -> Result<Option<AgentThread>, Error> {
        Ok(self
            .0
            .query_row(
                "SELECT cwd,model,effort,profile FROM agent_threads
                 WHERE owner=? AND provider=? AND thread=?",
                [owner, provider, thread],
                |r| {
                    Ok(AgentThread {
                        owner: owner.into(),
                        provider: provider.into(),
                        thread: thread.into(),
                        cwd: r.get(0)?,
                        model: r.get(1)?,
                        effort: r.get(2)?,
                        profile: r.get(3)?,
                    })
                },
            )
            .optional()?)
    }

    pub fn agent_threads(
        &self,
        owner: &str,
        provider: &str,
    ) -> Result<Vec<(AgentThread, u64)>, Error> {
        let mut stmt = self.0.prepare(
            "SELECT thread,cwd,model,effort,profile,updated FROM agent_threads
             WHERE owner=? AND provider=? ORDER BY updated DESC, thread ASC",
        )?;
        let rows = stmt.query_map([owner, provider], |r| {
            Ok((
                AgentThread {
                    owner: owner.into(),
                    provider: provider.into(),
                    thread: r.get(0)?,
                    cwd: r.get(1)?,
                    model: r.get(2)?,
                    effort: r.get(3)?,
                    profile: r.get(4)?,
                },
                r.get::<_, u64>(5)?,
            ))
        })?;
        Ok(rows.collect::<Result<Vec<_>, _>>()?)
    }

    pub fn open_bound_request(
        &self,
        owner: &str,
        provider: &str,
        thread: &str,
        exclude_request_id: &str,
    ) -> Result<bool, Error> {
        Ok(self
            .0
            .query_row(
                "SELECT 1 FROM requests
                 WHERE terminal = 0 AND owner_id = ?1 AND request_id != ?4
                 AND json_extract(receipt, '$.target.provider') = ?2
                 AND json_extract(receipt, '$.target.thread_id') = ?3
                 LIMIT 1",
                params![owner, provider, thread, exclude_request_id],
                |_| Ok(()),
            )
            .optional()?
            .is_some())
    }

    /// Atomically bind an Antigravity `conversation_id` observed in `init` to a new-thread
    /// request, insert the initial `agent_threads` row, and (for `full_access`) create the
    /// thread grant row and record `job.generation` in the same SQLite transaction.
    pub fn bind_antigravity_thread(
        &mut self,
        owner: &str,
        request_id: &str,
        conversation_id: &str,
        trusted_owner_full_access: bool,
        now: Timestamp,
    ) -> Result<BindOutcome, Error> {
        let txn = self
            .0
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let raw: Option<String> = txn
            .query_row(
                "SELECT receipt FROM requests WHERE owner_id = ? AND request_id = ?",
                [owner, request_id],
                |row| row.get(0),
            )
            .optional()?;
        let mut receipt: Receipt = serde_json::from_str(&raw.ok_or(Error::InvalidAcceptance)?)?;
        // Step 1: idempotency check BEFORE checking `new-<id>`.
        if receipt.target.thread_id == conversation_id {
            return Ok(BindOutcome::Bound(Box::new(receipt)));
        }
        let expected_placeholder = format!("new-{request_id}");
        if receipt.target.thread_id != expected_placeholder {
            return Ok(BindOutcome::Conflict);
        }
        // Step 2: collision guard (excluding this request's own row).
        let provider = "antigravity-v1";
        let other_receipt = txn
            .query_row(
                "SELECT 1 FROM requests
                 WHERE owner_id = ?1 AND request_id != ?2
                 AND json_extract(receipt, '$.target.provider') = ?3
                 AND json_extract(receipt, '$.target.thread_id') = ?4
                 LIMIT 1",
                params![owner, request_id, provider, conversation_id],
                |_| Ok(()),
            )
            .optional()?
            .is_some();
        let existing_grant = txn
            .query_row(
                "SELECT 1 FROM thread_grants WHERE owner = ?1 AND provider = ?2 AND thread = ?3 LIMIT 1",
                params![owner, provider, conversation_id],
                |_| Ok(()),
            )
            .optional()?
            .is_some();
        let existing_thread = txn
            .query_row(
                "SELECT 1 FROM agent_threads WHERE owner = ?1 AND provider = ?2 AND thread = ?3 LIMIT 1",
                params![owner, provider, conversation_id],
                |_| Ok(()),
            )
            .optional()?
            .is_some();
        if other_receipt || existing_grant || existing_thread {
            return Ok(BindOutcome::Conflict);
        }
        // Step 3: rebind receipt, keep `created_by_bridge = true`.
        receipt.target.thread_id = conversation_id.to_owned();
        let job = receipt.job.as_mut().ok_or(Error::InvalidAcceptance)?;
        job.new_session = false;
        let cwd = job.cwd.clone().ok_or(Error::InvalidAcceptance)?;
        let model = job.model.clone();
        let effort = job.start_effort.clone();
        let profile = job.profile.ok_or(Error::InvalidAcceptance)?;
        let profile_str = serde_json::to_value(profile)?
            .as_str()
            .ok_or(Error::InvalidAcceptance)?
            .to_owned();
        // Step 4: insert initial `agent_threads` row so even interrupted turns stay continuable.
        upsert_agent_thread(
            &txn,
            &AgentThread {
                owner: owner.into(),
                provider: provider.into(),
                thread: conversation_id.into(),
                cwd,
                model,
                effort,
                profile: profile_str,
            },
            now,
        )?;
        // Step 5: for `full_access`, create grant in the same transaction when authorized.
        if profile == crate::gateway::Permissions::FullAccess {
            if job.approved || trusted_owner_full_access {
                let automatic = !job.approved;
                let generation: u64 = txn.query_row(
                    "INSERT INTO thread_grants(owner,provider,thread,generation,approved,revoked,automatic)
                     VALUES(?1,?2,?3,1,?4,NULL,?5)
                     RETURNING generation",
                    params![owner, provider, conversation_id, now, automatic],
                    |row| row.get(0),
                )?;
                job.generation = Some(generation);
                job.approved = false;
                job.confirmation_until = None;
            } else {
                job.generation = None;
            }
        }
        if txn.execute(
            "UPDATE requests SET receipt=? WHERE request_id=? AND owner_id=?",
            params![
                serde_json::to_string(&receipt)?,
                receipt.request_id,
                receipt.owner_id
            ],
        )? != 1
        {
            return Err(Error::InvalidAcceptance);
        }
        txn.commit()?;
        Ok(BindOutcome::Bound(Box::new(receipt)))
    }

    pub fn expire_contents(&mut self, now: Timestamp) -> Result<usize, Error> {
        Ok(self.0.execute(
            "UPDATE requests SET message = NULL, result = NULL
             WHERE content_deadline <= ? AND (message IS NOT NULL OR result IS NOT NULL)",
            [now],
        )?)
    }
}

fn upsert_agent_thread(
    connection: &Connection,
    t: &AgentThread,
    now: Timestamp,
) -> Result<(), Error> {
    connection.execute(
        "INSERT INTO agent_threads(owner,provider,thread,cwd,model,effort,profile,updated)
         VALUES(?,?,?,?,?,?,?,?) ON CONFLICT(owner,provider,thread) DO UPDATE SET
         cwd=excluded.cwd,model=excluded.model,effort=excluded.effort,
         profile=excluded.profile,updated=excluded.updated",
        params![
            t.owner, t.provider, t.thread, t.cwd, t.model, t.effort, t.profile, now
        ],
    )?;
    Ok(())
}

fn check_quota(
    connection: &Connection,
    target: &crate::idempotency::TargetIdentity,
) -> Result<Option<Acceptance>, Error> {
    let mut statement =
        connection.prepare("SELECT receipt, state FROM requests WHERE terminal = 0")?;
    let rows = statement.query_map([], |row| {
        Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
    })?;
    let mut total = 0;
    let mut target_count = 0;
    for row in rows {
        let (receipt, state) = row?;
        let receipt: Receipt = serde_json::from_str(&receipt)?;
        let state = decode_state(&state)?;
        let same_target = target.provider == receipt.target.provider
            && target.host == receipt.target.host
            && target.thread_id == receipt.target.thread_id;
        if state.status == crate::Status::ApprovalExpired {
            continue;
        }
        if target.provider != "codex-v2"
            && matches!(
                state.status,
                crate::Status::DeliveryUnknown | crate::Status::OutcomeUnknown
            )
        {
            if same_target {
                return Ok(Some(Acceptance::TargetBlocked));
            }
        } else {
            total += 1;
            target_count += usize::from(same_target);
        }
    }
    Ok((total >= 20 || target_count >= 5).then_some(Acceptance::QuotaExceeded))
}

fn load_receipt(connection: &Connection, owner: &str, key: &str) -> Result<Option<Receipt>, Error> {
    let raw: Option<String> = connection
        .query_row(
            "SELECT receipt FROM requests WHERE owner_id = ? AND idempotency_key = ?",
            [owner, key],
            |row| row.get(0),
        )
        .optional()?;
    raw.map(|raw| serde_json::from_str(&raw).map_err(Error::from))
        .transpose()
}

fn load_request(connection: &Connection, id: &str) -> Result<Option<SavedRequest>, Error> {
    let row: Option<(String, u64)> = connection
        .query_row(
            "SELECT state, version FROM requests WHERE request_id = ?",
            [id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    row.map(|(state, version)| {
        Ok(SavedRequest {
            state: decode_state(&state)?,
            version,
        })
    })
    .transpose()
}

type Job = Box<dyn FnOnce(&mut Store) + Send>;

#[derive(Clone)]
pub struct Worker(mpsc::Sender<Job>);

impl Worker {
    pub async fn start(path: PathBuf) -> Result<Self, Error> {
        let (jobs, mut queue) = mpsc::channel::<Job>(256);
        let (ready, started) = oneshot::channel();
        std::thread::Builder::new()
            .name("bridge-sqlite".into())
            .spawn(move || {
                let mut store = match Store::open(path) {
                    Ok(store) => store,
                    Err(error) => {
                        let _ = ready.send(Err(error));
                        return;
                    }
                };
                if ready.send(Ok(())).is_err() {
                    return;
                }
                while let Some(job) = queue.blocking_recv() {
                    job(&mut store);
                }
            })
            .map_err(|_| Error::WorkerUnavailable)?;
        started.await.map_err(|_| Error::WorkerUnavailable)??;
        Ok(Self(jobs))
    }

    /// Admit new work without delaying an already accepted event.
    pub async fn try_call<T, F>(&self, operation: F) -> Result<T, Error>
    where
        T: Send + 'static,
        F: FnOnce(&mut Store) -> Result<T, Error> + Send + 'static,
    {
        let (job, reply) = make_job(operation);
        self.0.try_send(job).map_err(|error| match error {
            mpsc::error::TrySendError::Full(_) => Error::Busy,
            mpsc::error::TrySendError::Closed(_) => Error::WorkerUnavailable,
        })?;
        reply.await.map_err(|_| Error::WorkerUnavailable)?
    }

    /// Backpressure for previously accepted work. Never call from the WebSocket reader.
    pub async fn call<T, F>(&self, operation: F) -> Result<T, Error>
    where
        T: Send + 'static,
        F: FnOnce(&mut Store) -> Result<T, Error> + Send + 'static,
    {
        let (job, reply) = make_job(operation);
        self.0
            .send(job)
            .await
            .map_err(|_| Error::WorkerUnavailable)?;
        reply.await.map_err(|_| Error::WorkerUnavailable)?
    }
}

fn make_job<T, F>(operation: F) -> (Job, oneshot::Receiver<Result<T, Error>>)
where
    T: Send + 'static,
    F: FnOnce(&mut Store) -> Result<T, Error> + Send + 'static,
{
    let (send, receive) = oneshot::channel();
    (
        Box::new(move |store| {
            let _ = send.send(operation(store));
        }),
        receive,
    )
}
