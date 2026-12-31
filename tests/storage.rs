use mcp_coding_agent_bridge::idempotency::{Receipt, Replay, Submission, TargetIdentity, replay};
use mcp_coding_agent_bridge::storage::{Acceptance, Error, Payloads, Store, Worker};
use mcp_coding_agent_bridge::*;
use std::{
    path::PathBuf,
    sync::atomic::{AtomicUsize, Ordering},
};

struct TestDb(PathBuf);

impl TestDb {
    fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "agent-bridge-bridge-test-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }

    fn path(&self) -> PathBuf {
        self.0.join("requests.sqlite3")
    }
    fn open(&self) -> Store {
        Store::open(self.path()).unwrap()
    }
}

impl Drop for TestDb {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn input() -> Submission<'static> {
    Submission {
        alias: "test",
        message: "test message",
        conversation_handle: None,
        parent_request_id: None,
    }
}

fn receipt(id: &str) -> Receipt {
    Receipt::new(
        "owner".into(),
        "key".into(),
        id.into(),
        TargetIdentity {
            provider: "codex".into(),
            host: "agent-bridge".into(),
            requested_alias: "test".into(),
            thread_id: "thread".into(),
        },
        &input(),
    )
}

fn accept(store: &mut Store) {
    assert_eq!(
        store
            .accept(&receipt("request"), &input(), Request::accepted(0, 1))
            .unwrap(),
        Acceptance::Inserted
    );
}

fn apply(store: &mut Store, event: Event) -> Vec<Action> {
    let version = store.request("request").unwrap().unwrap().version;
    store
        .apply("request", version, event, 1, None)
        .unwrap()
        .actions
}

fn reserve(store: &mut Store) {
    apply(store, Event::RecheckAccepted);
    apply(store, Event::SubscriptionReady);
    assert_eq!(
        apply(store, Event::ReserveDispatch),
        [Action::SubmitMessage]
    );
}

#[test]
fn reserved_dispatch_survives_disconnect_before_queue_confirmation() {
    let db = TestDb::new();
    let mut store = db.open();
    accept(&mut store);
    // Simulate process termination after the reservation and before recording an RPC result.
    reserve(&mut store);
    drop(store);
    let mut store = db.open();
    let open = store.open_requests().unwrap();
    assert_eq!(open.len(), 1);
    assert_eq!(open[0].1.state.phase, Phase::Dispatching);
    assert!(apply(&mut store, Event::ReserveDispatch).is_empty());
    assert_eq!(apply(&mut store, Event::Reconcile), [Action::Reconcile]);
    apply(&mut store, Event::NoMatch);
    assert_eq!(
        store.request("request").unwrap().unwrap().state.status,
        Status::DeliveryUnknown
    );
}

#[test]
fn sqlite_atomically_deduplicates_concurrent_acceptance_and_locks_transitions() {
    let db = TestDb::new();
    let barrier = std::sync::Barrier::new(2);
    let decisions = std::thread::scope(|scope| {
        let handles: Vec<_> = ["first", "second"]
            .into_iter()
            .map(|id| {
                let mut store = db.open();
                let barrier = &barrier;
                scope.spawn(move || {
                    barrier.wait();
                    store
                        .accept(&receipt(id), &input(), Request::accepted(0, 1))
                        .unwrap()
                })
            })
            .collect();
        handles
            .into_iter()
            .map(|handle| handle.join().unwrap())
            .collect::<Vec<_>>()
    });
    assert_eq!(
        decisions
            .iter()
            .filter(|decision| **decision == Acceptance::Inserted)
            .count(),
        1
    );
    let mut store = db.open();
    let id = store.receipt("owner", "key").unwrap().unwrap().request_id;
    store
        .apply(&id, 0, Event::RecheckAccepted, 1, None)
        .unwrap();
    assert!(matches!(
        store.apply(&id, 0, Event::ReserveDispatch, 1, None),
        Err(Error::StaleVersion)
    ));
}

#[test]
fn approval_ids_survive_sqlite_roundtrip() {
    let db = TestDb::new();
    let mut store = db.open();
    accept(&mut store);
    reserve(&mut store);
    apply(&mut store, Event::TurnObserved("turn".into()));
    for request_id in [RpcId::Number(42), RpcId::Text("42".into())] {
        apply(
            &mut store,
            Event::ApprovalOpened {
                id: ApprovalId {
                    daemon_generation: 3,
                    request_id,
                },
                turn_id: "turn".into(),
            },
        );
    }
    drop(store);
    let state = db.open().request("request").unwrap().unwrap().state;
    assert_eq!(state.approvals.len(), 2);
    assert_eq!(state.status, Status::WaitingApproval);
}

#[test]
fn completion_commits_result_and_retains_idempotency_after_expiry() {
    let db = TestDb::new();
    let mut store = db.open();
    accept(&mut store);
    reserve(&mut store);
    let version = store.request("request").unwrap().unwrap().version;
    let end = Event::TurnEnded {
        turn_id: "turn".into(),
        end: TurnEnd::Completed {
            result_complete: true,
        },
    };
    assert!(
        store
            .apply("request", version, end.clone(), 2, None)
            .is_err()
    );
    assert_eq!(store.request("request").unwrap().unwrap().version, version);
    store
        .apply("request", version, end, 2, Some("test response"))
        .unwrap();
    assert_eq!(
        store
            .payloads("request")
            .unwrap()
            .unwrap()
            .result
            .as_deref(),
        Some("test response")
    );
    apply(&mut store, Event::Revoke);
    drop(store);

    let mut store = db.open();
    store.expire_contents(2 + CONTENT_RETENTION).unwrap();
    let old = store.receipt("owner", "key").unwrap().unwrap();
    assert_eq!(
        replay(Some(&old), "owner", "key", &input()),
        Replay::Existing("request")
    );
    assert_eq!(
        store.payloads("request").unwrap(),
        Some(Payloads {
            message: None,
            result: None
        })
    );
    let state = store.request("request").unwrap().unwrap().state;
    assert_eq!(
        disclosure(&state, true, Grant::Current(2), 2 + CONTENT_RETENTION),
        Disclosure::RequestRevoked
    );
    assert_eq!(
        store
            .accept(
                &receipt("another-request"),
                &input(),
                Request::accepted(3, 2)
            )
            .unwrap(),
        Acceptance::Existing("request".into())
    );
}

#[tokio::test(flavor = "current_thread")]
async fn worker_persists_on_its_own_thread() {
    let db = TestDb::new();
    let worker = Worker::start(db.path()).await.unwrap();
    worker
        .call(|store| {
            accept(store);
            Ok(())
        })
        .await
        .unwrap();
    let open = worker
        .try_call(|store| Ok(store.open_requests()?.len()))
        .await
        .unwrap();
    assert_eq!(open, 1);
}

#[test]
fn unresolved_target_blocks_new_keys_but_not_existing_replays() {
    let db = TestDb::new();
    let mut store = db.open();
    accept(&mut store);
    reserve(&mut store);
    apply(&mut store, Event::NoMatch);
    assert_eq!(
        store
            .accept(&receipt("retry"), &input(), Request::accepted(2, 1))
            .unwrap(),
        Acceptance::Existing("request".into())
    );
    let mut new = receipt("new");
    new.idempotency_key = "new-key".into();
    assert_eq!(
        store
            .accept(&new, &input(), Request::accepted(2, 1))
            .unwrap(),
        Acceptance::TargetBlocked
    );
}

#[test]
fn schema_3_grants_move_to_codex_unchanged() {
    let db = TestDb::new();
    let old = rusqlite::Connection::open(db.path()).unwrap();
    for sql in [
        include_str!("../migrations/001.sql"),
        include_str!("../migrations/002.sql"),
        include_str!("../migrations/003.sql"),
    ] {
        old.execute_batch(sql).unwrap();
    }
    old.execute_batch(
        "INSERT INTO thread_grants VALUES('owner','active',3,10,NULL,1);
         INSERT INTO thread_grants VALUES('owner','revoked',2,11,12,0);",
    )
    .unwrap();
    drop(old);
    // Opening twice also proves that the migration runs only once.
    drop(db.open());
    drop(db.open());
    let new = rusqlite::Connection::open(db.path()).unwrap();
    let rows: Vec<(String, String, i64, i64, Option<i64>, bool)> = new
        .prepare(
            "SELECT provider,thread,generation,approved,revoked,automatic
             FROM thread_grants ORDER BY thread",
        )
        .unwrap()
        .query_map([], |r| {
            Ok((
                r.get(0)?,
                r.get(1)?,
                r.get(2)?,
                r.get(3)?,
                r.get(4)?,
                r.get(5)?,
            ))
        })
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(
        rows,
        [
            ("codex-v2".into(), "active".into(), 3, 10, None, true),
            ("codex-v2".into(), "revoked".into(), 2, 11, Some(12), false),
        ]
    );
}

#[test]
fn schema_4_migrates_claude_threads_to_agent_threads() {
    let db = TestDb::new();
    let old = rusqlite::Connection::open(db.path()).unwrap();
    for sql in [
        include_str!("../migrations/001.sql"),
        include_str!("../migrations/002.sql"),
        include_str!("../migrations/003.sql"),
        include_str!("../migrations/004.sql"),
    ] {
        old.execute_batch(sql).unwrap();
    }
    old.execute_batch(
        "INSERT INTO claude_threads VALUES('owner','t1','/w','m','low','read_only',42);",
    )
    .unwrap();
    drop(old);
    let store = db.open();
    let row = store
        .agent_thread("owner", "claude-v1", "t1")
        .unwrap()
        .unwrap();
    assert_eq!(row.provider, "claude-v1");
    assert_eq!(row.cwd, "/w");
    assert_eq!(row.profile, "read_only");
    assert!(
        store
            .agent_thread("owner", "antigravity-v1", "t1")
            .unwrap()
            .is_none()
    );
}

#[test]
fn bind_antigravity_thread_is_atomic_idempotent_and_rejects_collisions() {
    let db = TestDb::new();
    let mut store = db.open();
    let req_id = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    let cid = "11111111-2222-4333-8444-555555555555";
    let mut r = Receipt::new(
        "owner".into(),
        "k1".into(),
        req_id.into(),
        TargetIdentity {
            provider: "antigravity-v1".into(),
            host: "agent-bridge".into(),
            requested_alias: "test".into(),
            thread_id: format!("new-{req_id}"),
        },
        &input(),
    );
    r.job = Some(mcp_coding_agent_bridge::idempotency::Job {
        cwd: Some("/srv/workspaces/standalone/x".into()),
        model: Some("gemini-4-hydrogen-low".into()),
        profile: Some(mcp_coding_agent_bridge::gateway::Permissions::FullAccess),
        new_session: true,
        created_by_bridge: true,
        ..Default::default()
    });
    assert_eq!(
        store.accept(&r, &input(), Request::accepted(0, 1)).unwrap(),
        Acceptance::Inserted
    );
    // Fresh bind succeeds, inserts agent_threads row AND full_access grant.
    let mcp_coding_agent_bridge::storage::BindOutcome::Bound(bound) = store
        .bind_antigravity_thread("owner", req_id, cid, true, 10)
        .unwrap()
    else {
        panic!("expected bound");
    };
    assert_eq!(bound.target.thread_id, cid);
    assert_eq!(bound.job.as_ref().unwrap().generation, Some(1));
    assert!(!bound.job.as_ref().unwrap().new_session);
    assert!(bound.job.as_ref().unwrap().created_by_bridge);
    assert!(
        store
            .agent_thread("owner", "antigravity-v1", cid)
            .unwrap()
            .is_some()
    );
    assert!(
        store
            .open_bound_request("owner", "antigravity-v1", cid, "other")
            .unwrap()
    );
    assert!(
        !store
            .open_bound_request("owner", "antigravity-v1", cid, req_id)
            .unwrap()
    );

    // Idempotent retry on same UUID succeeds.
    assert!(matches!(
        store
            .bind_antigravity_thread("owner", req_id, cid, true, 11)
            .unwrap(),
        mcp_coding_agent_bridge::storage::BindOutcome::Bound(_)
    ));

    // Rebinding to a different UUID fails with Conflict.
    assert!(matches!(
        store
            .bind_antigravity_thread(
                "owner",
                req_id,
                "99999999-2222-4333-8444-555555555555",
                true,
                12
            )
            .unwrap(),
        mcp_coding_agent_bridge::storage::BindOutcome::Conflict
    ));

    // A second request observing an already-used conversation_id fails with Conflict.
    let req2 = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    let mut r2 = Receipt::new(
        "owner".into(),
        "k2".into(),
        req2.into(),
        TargetIdentity {
            provider: "antigravity-v1".into(),
            host: "agent-bridge".into(),
            requested_alias: "test".into(),
            thread_id: format!("new-{req2}"),
        },
        &input(),
    );
    r2.job = r.job.clone();
    r2.job.as_mut().unwrap().new_session = true;
    r2.job.as_mut().unwrap().generation = None;
    assert_eq!(
        store
            .accept(&r2, &input(), Request::accepted(0, 1))
            .unwrap(),
        Acceptance::Inserted
    );
    assert!(matches!(
        store
            .bind_antigravity_thread("owner", req2, cid, true, 13)
            .unwrap(),
        mcp_coding_agent_bridge::storage::BindOutcome::Conflict
    ));
}

#[test]
fn schema_six_classifies_existing_receipts_without_changing_their_digest() {
    let db = TestDb::new();
    let conn = rusqlite::Connection::open(db.path()).unwrap();
    for sql in [
        include_str!("../migrations/001.sql"),
        include_str!("../migrations/002.sql"),
        include_str!("../migrations/003.sql"),
        include_str!("../migrations/004.sql"),
        include_str!("../migrations/005.sql"),
    ] {
        conn.execute_batch(sql).unwrap();
    }
    for provider in ["codex", "codex-v2", "claude-v1", "antigravity-v1"] {
        let mut old = serde_json::to_value(receipt(provider)).unwrap();
        old.as_object_mut().unwrap().remove("scheme");
        old["target"]["provider"] = provider.into();
        old["idempotency_key"] = provider.into();
        conn.execute("INSERT INTO requests(request_id,owner_id,idempotency_key,receipt,state) VALUES(?1,'owner',?1,?2,'{}')",rusqlite::params![provider,old.to_string()]).unwrap();
    }
    drop(conn);
    let store = db.open();
    for provider in ["codex", "codex-v2", "claude-v1", "antigravity-v1"] {
        let saved =
            serde_json::to_value(store.receipt("owner", provider).unwrap().unwrap()).unwrap();
        assert_eq!(saved["scheme"], if provider == "codex" { 1 } else { 2 });
        assert_eq!(
            saved["digest"],
            serde_json::to_value(receipt(provider)).unwrap()["digest"]
        );
    }
}
