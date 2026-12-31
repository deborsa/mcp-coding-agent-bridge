//! A scoped live check for a pre-authorized, already loaded test conversation.
use crate::{
    Action, Event, Grant, Outcome, Phase, Request, TurnEnd,
    codex::{InputEvidence, Session, input_evidence},
    disclosure,
    idempotency::{Receipt, Submission, TargetIdentity},
    storage::{Acceptance, Worker},
};
use serde_json::Value;
use std::{
    fs, io,
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::time::timeout;

#[derive(Debug)]
pub enum Error {
    InvalidInput,
    Clock,
    UnsafeDatabase,
    AlreadyAttempted,
    Gate,
    MissingResponse,
    StillRunning,
    Deadline,
    Io(io::Error),
    Storage(crate::storage::Error),
    Codex(crate::codex::Error),
}

impl From<io::Error> for Error {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}
impl From<crate::storage::Error> for Error {
    fn from(error: crate::storage::Error) -> Self {
        Self::Storage(error)
    }
}
impl From<crate::codex::Error> for Error {
    fn from(error: crate::codex::Error) -> Self {
        Self::Codex(error)
    }
}

pub async fn run(
    socket_directory: &Path,
    executable: &Path,
    uid: u32,
    database: PathBuf,
    thread: &str,
    check_id: &str,
) -> Result<(), Error> {
    if !uuid_shape(thread) || !uuid_shape(check_id) {
        return Err(Error::InvalidInput);
    }
    let mut session = Session::connect(socket_directory, executable, uid).await?;
    session.client.check_test_target(thread).await?;
    prepare_database(&database, uid)?;
    let worker = Worker::start(database).await?;
    let id = check_id.to_owned();
    let marker = format!("AGENT-BRIDGE-CHECK-{check_id}");
    let prompt = format!("Reply only with this exact test marker. Do not use any tools. {marker}");
    let thread_owned = thread.to_owned();
    let prompt_owned = prompt.clone();
    let accepted_at = now()?;
    let id_owned = id.clone();
    let acceptance = worker
        .call(move |store| {
            let input = Submission {
                alias: "live-test",
                message: &prompt_owned,
                conversation_handle: None,
                parent_request_id: None,
            };
            let receipt = Receipt::new(
                "local-live-test".into(),
                id_owned.clone(),
                id_owned,
                TargetIdentity {
                    provider: "codex".into(),
                    host: "agent-bridge".into(),
                    requested_alias: input.alias.into(),
                    thread_id: thread_owned,
                },
                &input,
            );
            store.accept(&receipt, &input, Request::accepted(accepted_at, 1))
        })
        .await?;
    if acceptance != Acceptance::Inserted {
        return Err(Error::AlreadyAttempted);
    }

    commit(&worker, &id, Event::RecheckAccepted, None).await?;
    let target = session.client.attach_test_thread(thread).await?;
    commit(&worker, &id, Event::SubscriptionReady, None).await?;
    if commit(&worker, &id, Event::ReserveDispatch, None).await? != [Action::SubmitMessage] {
        return Err(Error::Gate);
    }

    let queue_id = match target.submit(&id, &prompt).await {
        Ok(queue_id) => queue_id,
        Err(error) => {
            commit(&worker, &id, Event::NoMatch, None).await?;
            return Err(error.into());
        }
    };
    commit(&worker, &id, Event::QueueConfirmed(queue_id), None).await?;
    let result = timeout(
        Duration::from_secs(90),
        observe(&mut session, &worker, thread, &id, &marker),
    )
    .await;
    match result {
        Ok(Ok(())) => Ok(()),
        Ok(Err(error)) => {
            commit(&worker, &id, Event::NoMatch, None).await?;
            Err(error)
        }
        Err(_) => {
            commit(&worker, &id, Event::NoMatch, None).await?;
            Err(Error::Deadline)
        }
    }
}

/// Recover a prior live check by its saved identity. Never submits another turn.
pub async fn recover(
    socket_directory: &Path,
    executable: &Path,
    uid: u32,
    database: PathBuf,
    thread: &str,
    check_id: &str,
) -> Result<(), Error> {
    if !uuid_shape(thread) || !uuid_shape(check_id) {
        return Err(Error::InvalidInput);
    }
    check_private_file(&database, uid)?;
    let worker = Worker::start(database).await?;
    let id = check_id.to_owned();
    let thread_owned = thread.to_owned();
    let saved = worker
        .call(move |store| {
            let receipt = store.receipt_by_request("local-live-test", &id)?;
            if receipt.is_some_and(|receipt| {
                receipt.target.provider == "codex"
                    && receipt.target.host == "agent-bridge"
                    && receipt.target.thread_id == thread_owned
            }) {
                store.request(&id)
            } else {
                Ok(None)
            }
        })
        .await?
        .ok_or(Error::Gate)?;
    let turn = saved.state.turn_id.ok_or(Error::MissingResponse)?;
    let session = Session::connect(socket_directory, executable, uid).await?;
    let turns = session.client.turns(thread).await?;
    let native_turn = turns
        .iter()
        .find(|item| item["id"].as_str() == Some(&turn))
        .ok_or(Error::MissingResponse)?;
    if native_turn["status"] == "inProgress" {
        return Err(Error::StillRunning);
    }
    let marker = format!("AGENT-BRIDGE-CHECK-{check_id}");
    verify_completion(
        &session,
        &worker,
        thread,
        &turn,
        check_id,
        &marker,
        native_turn,
    )
    .await
}

async fn observe(
    session: &mut Session,
    worker: &Worker,
    thread: &str,
    id: &str,
    marker: &str,
) -> Result<(), Error> {
    let mut turn = None;
    while let Some(notification) = session.notifications.recv().await {
        let params = &notification["params"];
        if params["threadId"].as_str() != Some(thread) {
            continue;
        }
        match notification["method"].as_str() {
            Some("item/started")
                if params["item"]["type"] == "userMessage"
                    && params["item"]["clientId"].as_str() == Some(id) =>
            {
                let id_in_event = params["turnId"].as_str().ok_or(Error::MissingResponse)?;
                if turn.as_deref().is_some_and(|seen| seen != id_in_event) {
                    return Err(Error::Gate);
                }
                turn = Some(id_in_event.to_owned());
                commit(worker, id, Event::TurnObserved(id_in_event.into()), None).await?;
            }
            Some("turn/completed")
                if turn.is_some() && params["turn"]["id"].as_str() == turn.as_deref() =>
            {
                let turn = turn.ok_or(Error::MissingResponse)?;
                return verify_completion(
                    session,
                    worker,
                    thread,
                    &turn,
                    id,
                    marker,
                    &params["turn"],
                )
                .await;
            }
            _ => {}
        }
    }
    Err(Error::MissingResponse)
}

async fn verify_completion(
    session: &Session,
    worker: &Worker,
    thread: &str,
    turn: &str,
    id: &str,
    marker: &str,
    native_turn: &Value,
) -> Result<(), Error> {
    if native_turn["status"] != "completed" {
        let end = if native_turn["status"] == "interrupted" {
            TurnEnd::Interrupted {
                confirmed_cancel_operation: None,
            }
        } else if native_turn["status"] == "failed" {
            TurnEnd::Failed
        } else {
            return Err(Error::MissingResponse);
        };
        commit(
            worker,
            id,
            Event::TurnEnded {
                turn_id: turn.into(),
                end,
            },
            None,
        )
        .await?;
        return Err(Error::MissingResponse);
    }
    let items = session.client.turn_items(thread, turn).await?;
    match input_evidence(&items, id, true) {
        InputEvidence::Exclusive => {
            commit(
                worker,
                id,
                Event::IntegrityConfirmed {
                    turn_id: turn.into(),
                },
                None,
            )
            .await?;
        }
        InputEvidence::Mixed => {
            commit(
                worker,
                id,
                Event::ForeignInput {
                    turn_id: turn.into(),
                },
                None,
            )
            .await?;
            return Err(Error::Gate);
        }
        InputEvidence::Unknown => return Err(Error::MissingResponse),
    }
    let mut answers = items
        .iter()
        .filter(|item| item["type"] == "agentMessage" && item["phase"] == "final_answer");
    let answer = answers
        .next()
        .and_then(|item| item["text"].as_str())
        .ok_or(Error::MissingResponse)?;
    if answers.next().is_some() || answer.trim() != marker {
        return Err(Error::MissingResponse);
    }
    commit(
        worker,
        id,
        Event::TurnEnded {
            turn_id: turn.into(),
            end: TurnEnd::Completed {
                result_complete: true,
            },
        },
        Some(answer.into()),
    )
    .await?;
    let id = id.to_owned();
    let saved = worker
        .call(move |store| store.request(&id))
        .await?
        .ok_or(Error::MissingResponse)?;
    if saved.state.phase != Phase::Terminal
        || saved.state.outcome != Some(Outcome::Completed)
        || disclosure(&saved.state, true, Grant::Current(1), now()?) != crate::Disclosure::Allowed
    {
        return Err(Error::Gate);
    }
    Ok(())
}

async fn commit(
    worker: &Worker,
    id: &str,
    event: Event,
    result: Option<String>,
) -> Result<Vec<Action>, Error> {
    let id = id.to_owned();
    let time = now()?;
    Ok(worker
        .call(move |store| {
            let previous = store
                .request(&id)?
                .ok_or(crate::storage::Error::StaleVersion)?;
            store
                .apply(&id, previous.version, event, time, result.as_deref())
                .map(|commit| commit.actions)
        })
        .await?)
}

fn now() -> Result<u64, Error> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|time| time.as_secs())
        .map_err(|_| Error::Clock)
}

fn check_private_file(path: &Path, uid: u32) -> Result<(), Error> {
    let parent = path.parent().ok_or(Error::UnsafeDatabase)?;
    let directory = fs::symlink_metadata(parent)?;
    let file = fs::symlink_metadata(path)?;
    if !directory.is_dir()
        || directory.uid() != uid
        || directory.mode() & 0o077 != 0
        || !file.is_file()
        || file.uid() != uid
        || file.mode() & 0o077 != 0
    {
        return Err(Error::UnsafeDatabase);
    }
    Ok(())
}

fn prepare_database(path: &Path, uid: u32) -> Result<(), Error> {
    let parent = path.parent().ok_or(Error::UnsafeDatabase)?;
    let meta = fs::symlink_metadata(parent)?;
    if !meta.is_dir() || meta.uid() != uid || meta.mode() & 0o077 != 0 {
        return Err(Error::UnsafeDatabase);
    }
    match fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
    {
        Ok(_) => {}
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
            check_private_file(path, uid)?;
        }
        Err(error) => return Err(error.into()),
    }
    Ok(())
}

pub fn uuid_shape(value: &str) -> bool {
    value.len() == 36
        && value.bytes().enumerate().all(|(index, byte)| {
            if matches!(index, 8 | 13 | 18 | 23) {
                byte == b'-'
            } else {
                byte.is_ascii_hexdigit()
            }
        })
}
