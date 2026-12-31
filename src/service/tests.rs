use super::*;
async fn broker() -> Arc<Broker> {
    Arc::new(Broker {
        cfg: Config {
            gateway_uid: 1,
            agent_uid: 2,
            owner: "test".into(),
            trusted_owner_full_access: false,
            progress_text: false,
            long_wait: false,
            legacy_fingerprints: None,
            projects_root: "/srv/workspaces/projects".into(),
            standalone_root: "/srv/workspaces/standalone".into(),
            database: ":memory:".into(),
            providers: Providers {
                codex: Some(CodexConfig {
                    enabled: true,
                    socket_directory: "/nonexistent".into(),
                    binary: "/nonexistent".into(),
                }),
                claude: None,
                antigravity: None,
            },
        },
        claude: None,
        antigravity: None,
        worker: Worker::start(":memory:".into()).await.unwrap(),
        active_targets: Default::default(),
        changed: Notify::new(),
        gate: Default::default(),
        model_cache: Default::default(),
        progress: Mutex::new(Progress::new("test".into())),
    })
}
fn target(thread: &str) -> TargetIdentity {
    TargetIdentity {
        provider: "codex-v2".into(),
        host: "local".into(),
        requested_alias: String::new(),
        thread_id: thread.into(),
    }
}
fn args(key: &str) -> SubmitArgs {
    serde_json::from_value(
        json!({"agent":"codex","thread_id":null,"project":"demo","message":"hello","idempotency_key":key}),
    )
    .unwrap()
}
#[tokio::test]
async fn replay_after_binding_keeps_original_arguments() {
    let b = broker().await;
    let mut r = b.accept(args("one")).await.unwrap();
    r.target.thread_id = "allocated".into();
    b.save(&r).await.unwrap();
    let mut second = args("one");
    second.r#async = true;
    assert_eq!(
        b.accept(second).await.unwrap().target.thread_id,
        "allocated"
    );
    let mut other = args("one");
    other.agent = AgentKind::Claude;
    assert_eq!(b.accept(other).await.unwrap_err(), "idempotency_conflict");
    for field in [
        "message",
        "project",
        "model",
        "effort",
        "permissions",
        "thread_id",
    ] {
        let mut changed = serde_json::to_value(args("one")).unwrap();
        changed[field] = if field == "permissions" {
            json!("read_only")
        } else {
            json!("other")
        };
        assert_eq!(
            b.accept(serde_json::from_value(changed).unwrap())
                .await
                .unwrap_err(),
            "idempotency_conflict"
        );
    }
}
#[tokio::test]
async fn revoked_grant_survives_reapproval_and_replay() {
    let b = broker().await;
    let mut r = b.accept(args("key")).await.unwrap();
    r.target.thread_id = "thread".into();
    b.grant(&mut r, false).await.unwrap();
    assert_eq!(b.generation(&target("thread")).await.unwrap(), Some(1));
    assert_eq!(b.generation(&target("other")).await.unwrap(), None);
    b.control(vec!["grants".into(), "revoke".into(), "thread".into()])
        .await
        .unwrap();
    let mut next = b.accept(args("new")).await.unwrap();
    next.target.thread_id = "thread".into();
    b.grant(&mut next, false).await.unwrap();
    assert_eq!(b.generation(&target("thread")).await.unwrap(), Some(2));
    let replay = b.accept(args("key")).await.unwrap();
    let view = b.view(replay.request_id, Default::default()).await.unwrap();
    assert_eq!(view["reason"], "revoked");
    assert!(view.get("result").is_none());
}
#[tokio::test]
async fn pending_is_not_missing_output() {
    let b = broker().await;
    let r = b.accept(args("job")).await.unwrap();
    let id = r.request_id.clone();
    let v = b.view(id.clone(), Default::default()).await.unwrap();
    assert_eq!(v["status"], "accepted");
    assert!(v.get("disclosure").is_none());
    b.cancel(&r).await.unwrap();
    let v = b.view(id, Default::default()).await.unwrap();
    assert_eq!(v["disclosure_reason"], "no_result");
}
#[tokio::test]
async fn one_reservation_under_concurrent_replay() {
    let b = broker().await;
    let (a, c) = tokio::join!(b.accept(args("key")), b.accept(args("key")));
    assert_eq!(a.unwrap().request_id, c.unwrap().request_id);
}
#[test]
fn missing_is_not_null() {
    let mut v = serde_json::to_value(args("a")).unwrap();
    v.as_object_mut().unwrap().remove("thread_id");
    assert!(serde_json::from_value::<SubmitArgs>(v).is_err());
    assert!(!cat::valid_name("../escape"));
    assert!(!cat::valid_name("/tmp/x"));
}
#[tokio::test]
async fn unknown_dispatch_consumes_one_of_five_slots() {
    let b = broker().await;
    for i in 0..6 {
        let mut a = args(&format!("quota-{i}"));
        a.thread_id = Some("00000000-0000-4000-8000-000000000001".into());
        a.project = None;
        let r = b.accept(a).await;
        if i == 5 {
            assert_eq!(r.unwrap_err(), "quota_exceeded");
            break;
        }
        let r = r.unwrap();
        for e in [
            Event::RecheckAccepted,
            Event::SubscriptionReady,
            Event::ReserveDispatch,
            Event::NoMatch,
        ] {
            b.apply(&r.request_id, e, None).await.unwrap();
        }
    }
}
#[tokio::test]
async fn expired_confirmation_cannot_grant() {
    let b = broker().await;
    let mut r = b.accept(args("expired")).await.unwrap();
    let j = r.job.as_mut().unwrap();
    j.profile = Some(Permissions::FullAccess);
    j.confirmation_until = Some(now() - 1);
    b.save(&r).await.unwrap();
    assert_eq!(
        b.control(vec![
            "approvals".into(),
            "approve".into(),
            r.request_id.clone()
        ])
        .await
        .unwrap_err(),
        "confirmation_not_pending"
    );
    assert_eq!(b.generation(&r.target).await.unwrap(), None);
}

#[tokio::test]
async fn automatic_access_is_scoped_and_does_not_reactivate_revoked_threads() {
    let mut b = broker().await;
    Arc::get_mut(&mut b).unwrap().cfg.trusted_owner_full_access = true;
    let mut r = b.accept(args("auto")).await.unwrap();
    b.full_access(&mut r, true).await.unwrap();
    assert_eq!(b.generation(&r.target).await.unwrap(), None);
    r.target.thread_id = "real-id".into();
    b.grant(&mut r, true).await.unwrap();
    assert_eq!(b.generation(&target("real-id")).await.unwrap(), Some(1));
    let mut other = b.accept(args("other")).await.unwrap();
    other.target.thread_id = "other-id".into();
    other.owner_id = "not-the-owner".into();
    assert_eq!(b.grant(&mut other, true).await, Err("approval_required"));
    assert_eq!(b.generation(&target("other-id")).await.unwrap(), None);
    b.control(vec!["grants".into(), "revoke".into(), "real-id".into()])
        .await
        .unwrap();
    let mut later = b.accept(args("later")).await.unwrap();
    later.target.thread_id = "real-id".into();
    assert_eq!(
        b.full_access(&mut later, false).await,
        Err("waiting_confirmation")
    );
    assert_eq!(b.generation(&target("real-id")).await.unwrap(), None);
    assert!(later.job.as_ref().unwrap().confirmation_until.is_some());
    b.grant(&mut later, false).await.unwrap();
    assert_eq!(b.generation(&target("real-id")).await.unwrap(), Some(2));
}

#[tokio::test]
async fn manual_mode_ignores_automatic_grants_but_preserves_manual_grants() {
    let mut b = broker().await;
    let mut r = b.accept(args("manual")).await.unwrap();
    assert_eq!(
        b.full_access(&mut r, true).await,
        Err("waiting_confirmation")
    );
    r.target.thread_id = "manual".into();
    b.grant(&mut r, false).await.unwrap();
    Arc::get_mut(&mut b).unwrap().cfg.trusted_owner_full_access = true;
    let mut other = b.accept(args("existing")).await.unwrap();
    other.target.thread_id = "existing".into();
    b.full_access(&mut other, false).await.unwrap();
    assert_eq!(b.generation(&target("existing")).await.unwrap(), Some(1));
    Arc::get_mut(&mut b).unwrap().cfg.trusted_owner_full_access = false;
    assert_eq!(b.generation(&target("existing")).await.unwrap(), None);
    assert_eq!(b.generation(&target("manual")).await.unwrap(), Some(1));
}

async fn activate(b: &Broker, id: &str) {
    for e in [
        Event::RecheckAccepted,
        Event::SubscriptionReady,
        Event::ReserveDispatch,
        Event::TurnObserved("turn".into()),
    ] {
        b.apply(id, e, None).await.unwrap();
    }
}

#[tokio::test]
async fn progress_text_needs_the_owner_setting_and_ends_with_mixed_input() {
    let mut b = broker().await;
    let r = b.accept(args("progress")).await.unwrap();
    let id = r.request_id.clone();
    activate(&b, &id).await;
    b.step(&id, Step::Activity("command"));
    b.step(&id, Step::Text("provisional".into()));
    let look = || control::View {
        progress: true,
        ..Default::default()
    };
    let v = b.view(id.clone(), look()).await.unwrap();
    assert_eq!(v["progress"].as_array().unwrap().len(), 1);
    Arc::get_mut(&mut b).unwrap().cfg.progress_text = true;
    let v = b.view(id.clone(), look()).await.unwrap();
    assert_eq!(v["progress"][1]["text"], "provisional");
    b.apply(
        &id,
        Event::ForeignInput {
            turn_id: "turn".into(),
        },
        None,
    )
    .await
    .unwrap();
    let v = b.view(id, look()).await.unwrap();
    assert!(v.get("progress").is_none());
}

#[tokio::test]
async fn waiting_is_bounded_and_wakes_on_new_progress() {
    let b = broker().await;
    let r = b.accept(args("wait")).await.unwrap();
    let id = r.request_id.clone();
    activate(&b, &id).await;
    let v = b
        .view(
            id.clone(),
            control::View {
                wait: 1,
                progress: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(v["status"], "running");
    assert!(v["hint"].is_string());
    let after = v["progress_cursor"].as_str().map(String::from);
    let waiter = b.clone();
    let name = id.clone();
    let task = tokio::spawn(async move {
        waiter
            .view(
                name,
                control::View {
                    wait: 45,
                    progress: true,
                    after,
                    ..Default::default()
                },
            )
            .await
    });
    tokio::task::yield_now().await;
    b.step(&id, Step::Activity("command"));
    let v = task.await.unwrap().unwrap();
    assert_eq!(v["progress"][0]["step"], "command");
    assert!(v.get("hint").is_none());
}

#[tokio::test]
async fn disconnect_ends_the_waiter_but_not_the_job() {
    let b = broker().await;
    let r = b.accept(args("gone")).await.unwrap();
    activate(&b, &r.request_id).await;
    let (client, server) = UnixStream::pair().unwrap();
    let request = serde_json::from_value(
        json!({"operation":"result","request_id":r.request_id,"wait_seconds":45}),
    )
    .unwrap();
    let broker = b.clone();
    let task = tokio::spawn(async move {
        broker
            .exchange(
                server,
                Envelope {
                    stream: true,
                    request,
                },
            )
            .await
    });
    drop(client);
    timeout(Duration::from_secs(5), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_ne!(b.state(&r.request_id).await.unwrap().phase, Phase::Terminal);
}

#[test]
fn agent_is_required_and_the_host_name_is_no_longer_accepted() {
    for agent in [None, Some("agent-bridge"), Some("")] {
        let mut v = serde_json::to_value(args("a")).unwrap();
        v.as_object_mut().unwrap().remove("agent");
        if let Some(agent) = agent {
            v["agent"] = json!(agent);
        }
        assert!(serde_json::from_value::<SubmitArgs>(v).is_err());
    }
}

#[tokio::test]
async fn codex_keeps_the_alias_stored_by_v2() {
    let b = broker().await;
    let r = b.accept(args("legacy")).await.unwrap();
    assert_eq!(
        r.target.requested_alias,
        r#"{"agent":"codex","thread_id":null,"project":"demo","model":null,"permissions":null}"#
    );
}

#[tokio::test]
async fn equal_thread_ids_have_separate_grants() {
    let b = broker().await;
    let mut codex = b.accept(args("codex")).await.unwrap();
    codex.target.thread_id = "same".into();
    b.grant(&mut codex, false).await.unwrap();
    let mut claude = b.accept(args("claude")).await.unwrap();
    claude.target.thread_id = "same".into();
    claude.target.provider = "claude-v1".into();
    assert_eq!(b.generation(&claude.target).await.unwrap(), None);
    b.grant(&mut claude, false).await.unwrap();
    let revoke = |rest: &[&str]| {
        ["grants", "revoke"]
            .iter()
            .chain(rest)
            .map(|v| v.to_string())
            .collect()
    };
    assert_eq!(
        b.control(revoke(&["same"])).await.unwrap_err(),
        "ambiguous_agent"
    );
    b.control(revoke(&["--agent", "claude", "same"]))
        .await
        .unwrap();
    assert_eq!(b.generation(&claude.target).await.unwrap(), None);
    assert_eq!(b.generation(&codex.target).await.unwrap(), Some(1));
}

#[test]
fn independent_provider_configurations() {
    let base: Value =
        serde_json::from_str(include_str!("../../examples/all-providers.json")).unwrap();
    for mask in 0..8 {
        let mut value = base.clone();
        for (i, key) in ["codex", "claude", "antigravity"].iter().enumerate() {
            if mask & (1 << i) == 0 {
                value["providers"].as_object_mut().unwrap().remove(*key);
            }
        }
        let cfg: Config = serde_json::from_value(value).unwrap();
        cfg.validate().unwrap();
        assert_eq!(cfg.active(), mask != 0);
        assert_eq!(cfg.codex().is_ok(), mask & 1 != 0);
    }
    for (field, val) in [
        ("agent_uid", json!(0)),
        ("database", json!("/var/lib/agent-bridge/..")),
        (
            "database",
            json!("/var/lib/agent-bridge/jobs/claude/state.db"),
        ),
        ("gateway_uid", json!(1000)),
        ("projects_root", json!("/var/lib/agent-bridge/project")),
        ("standalone_root", json!("/srv/workspaces/projects/other")),
    ] {
        let mut value = base.clone();
        value[field] = val;
        assert!(
            serde_json::from_value::<Config>(value)
                .unwrap()
                .validate()
                .is_err()
        );
    }
    for name in ["", "codex-v42", "claude-v12", "antigravity-v9", "other"] {
        assert_eq!(AgentKind::from_provider(name), Err("unknown_provider"));
    }
}

#[tokio::test]
async fn replay_survives_provider_disable() {
    let mut b = broker().await;
    let receipt = b.accept(args("existing")).await.unwrap();
    Arc::get_mut(&mut b).unwrap().cfg.providers.codex = None;
    assert_eq!(
        b.accept(args("existing")).await.unwrap().request_id,
        receipt.request_id
    );
    assert_eq!(
        b.accept(args("new")).await.unwrap_err(),
        "agent_unavailable"
    );
    let mut conflict = args("existing");
    conflict.message = "changed".into();
    assert_eq!(
        b.accept(conflict).await.unwrap_err(),
        "idempotency_conflict"
    );
}
