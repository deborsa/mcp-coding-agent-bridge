use mcp_coding_agent_bridge::idempotency::{Receipt, Replay, Submission, TargetIdentity, replay};
use mcp_coding_agent_bridge::*;

const NOW: Timestamp = 100;
const GRANT: Grant = Grant::Current(7);

fn step(state: Request, event: Event) -> Request {
    transition(state, event, NOW).0
}

fn accepted() -> Request {
    Request::accepted(NOW, 7)
}

fn dispatching() -> Request {
    let state = step(accepted(), Event::RecheckAccepted);
    let state = step(state, Event::SubscriptionReady);
    step(state, Event::ReserveDispatch)
}

fn queued() -> Request {
    step(dispatching(), Event::QueueConfirmed("queue".into()))
}

fn active() -> Request {
    step(queued(), Event::TurnObserved("turn".into()))
}

fn end(end: TurnEnd) -> Event {
    Event::TurnEnded {
        turn_id: "turn".into(),
        end,
    }
}

fn completed(state: Request) -> Request {
    step(
        state,
        end(TurnEnd::Completed {
            result_complete: true,
        }),
    )
}

fn confirm_integrity(state: Request) -> Request {
    step(
        state,
        Event::IntegrityConfirmed {
            turn_id: "turn".into(),
        },
    )
}

fn approval(value: i64) -> ApprovalId {
    ApprovalId {
        daemon_generation: 1,
        request_id: RpcId::Number(value),
    }
}

#[test]
fn only_one_reservation_and_only_after_subscription() {
    let (state, actions) = transition(accepted(), Event::ReserveDispatch, NOW);
    assert_eq!(state.phase, Phase::Accepted);
    assert!(actions.is_empty());
    let state = step(state, Event::RecheckAccepted);
    let state = step(state, Event::SubscriptionReady);
    let (state, actions) = transition(state, Event::ReserveDispatch, NOW);
    assert_eq!(state.phase, Phase::Dispatching);
    assert!(state.dispatch_reserved);
    assert_eq!(actions, [Action::SubmitMessage]);
    assert!(transition(state, Event::ReserveDispatch, NOW).1.is_empty());
}

#[test]
fn pre_dispatch_expiry_and_late_subscription() {
    for event in [
        Event::DispatchDeadlineExpired,
        Event::SubscriptionReady,
        Event::ReserveDispatch,
        Event::RecheckAccepted,
    ] {
        let state = step(accepted(), Event::RecheckAccepted);
        let state = step(state, Event::SubscriptionReady);
        let (state, actions) = transition(state, event, NOW + DISPATCH_WINDOW);
        assert_eq!(state.outcome, Some(Outcome::Cancelled));
        assert_eq!(state.reason.as_deref(), Some("expired"));
        assert!(!state.dispatch_reserved);
        assert!(actions.is_empty());
    }
    let state = dispatching();
    assert_eq!(
        transition(
            state.clone(),
            Event::DispatchDeadlineExpired,
            NOW + DISPATCH_WINDOW
        )
        .0,
        state
    );
}

#[test]
fn foreign_queue_blocks_and_recheck_preserves_deadline() {
    let state = step(accepted(), Event::RecheckAccepted);
    let state = step(state, Event::Blocked(BlockReason::ForeignQueue));
    assert_eq!(state.status, Status::Blocked(BlockReason::ForeignQueue));
    assert!(
        transition(state.clone(), Event::SubscriptionReady, NOW)
            .1
            .is_empty()
    );
    let (state, actions) = transition(state, Event::Reconcile, NOW + 50);
    assert_eq!(actions, [Action::CheckSubscription]);
    let state = step(state, Event::SubscriptionReady);
    assert_eq!(state.status, Status::Pending);
    assert_eq!(state.dispatch_deadline, NOW + DISPATCH_WINDOW);
}

#[test]
fn event_before_rpc_and_late_rejection_keep_active_phase() {
    let state = step(dispatching(), Event::TurnObserved("turn".into()));
    assert_eq!(state.phase, Phase::Active);
    let state = step(state, Event::DispatchRejected);
    assert_eq!(state.status, Status::Running);
    let state = step(state, Event::QueueConfirmed("queue".into()));
    assert_eq!(state.phase, Phase::Active);
    assert_eq!(state.queue_id.as_deref(), Some("queue"));
}

#[test]
fn queue_pause_and_missing_entry_never_resubmit() {
    let state = step(queued(), Event::Blocked(BlockReason::PausedQueue));
    assert_eq!(state.status, Status::Blocked(BlockReason::PausedQueue));
    let state = step(state, Event::NoMatch);
    assert_eq!(state.status, Status::DeliveryUnknown);
    assert_eq!(state.phase, Phase::Queued);
    assert!(
        transition(state.clone(), Event::ReserveDispatch, NOW)
            .1
            .is_empty()
    );
    assert_eq!(
        step(state, Event::TurnObserved("turn".into())).phase,
        Phase::Active
    );
}

#[test]
fn timeout_and_late_reconstruction_keep_highest_phase() {
    let (state, actions) = transition(dispatching(), Event::DispatchTimeout, NOW);
    assert_eq!(actions, [Action::Reconcile]);
    let state = step(state, Event::NoMatch);
    assert_eq!(state.status, Status::DeliveryUnknown);
    let state = step(state, Event::QueueConfirmed("queue".into()));
    assert_eq!(state.status, Status::Queued);
    let state = step(state, Event::TurnObserved("turn".into()));
    let state = step(state, Event::NoMatch);
    assert_eq!(state.status, Status::OutcomeUnknown);
    let state = step(state, Event::TurnObserved("turn".into()));
    assert_eq!(state.status, Status::Running);
}

#[test]
fn terminal_alternatives_and_reconstruction_without_start() {
    assert_eq!(
        step(dispatching(), Event::DispatchRejected).outcome,
        Some(Outcome::Failed)
    );
    assert_eq!(
        step(active(), end(TurnEnd::Failed)).outcome,
        Some(Outcome::Failed)
    );
    for state in [dispatching(), queued()] {
        let state = completed(state);
        assert_eq!(state.phase, Phase::Terminal);
        assert_eq!(state.outcome, Some(Outcome::Completed));
        assert_eq!(
            disclosure(&state, true, GRANT, NOW),
            Disclosure::IntegrityVerificationIncomplete
        );
        let state = confirm_integrity(state);
        assert_eq!(disclosure(&state, true, GRANT, NOW), Disclosure::Allowed);
        assert_eq!(step(state.clone(), end(TurnEnd::Failed)), state);
    }
    for (event, expected) in [
        (
            Event::MarkLost {
                reason: "reviewed evidence".into(),
            },
            Outcome::Lost,
        ),
        (
            Event::Close {
                reason: "stop tracking".into(),
            },
            Outcome::Closed,
        ),
    ] {
        let uncertain = step(dispatching(), Event::NoMatch);
        assert_eq!(step(uncertain, event).outcome, Some(expected));
    }
}

#[test]
fn disclosure_respects_priority_expiry_and_missing_result() {
    let complete = confirm_integrity(completed(active()));
    let cases = [
        (true, GRANT, NOW, Disclosure::Allowed),
        (true, Grant::Unknown, NOW, Disclosure::AuthorizationUnknown),
        (false, Grant::Unknown, NOW, Disclosure::Unauthorized),
        (true, Grant::Missing, NOW, Disclosure::GrantInvalid),
        (true, Grant::Current(8), NOW, Disclosure::GrantInvalid),
        (
            true,
            GRANT,
            NOW + CONTENT_RETENTION,
            Disclosure::ContentExpired,
        ),
    ];
    for (owner, grant, time, expected) in cases {
        assert_eq!(disclosure(&complete, owner, grant, time), expected);
    }
    for state in [
        step(active(), end(TurnEnd::Failed)),
        step(
            accepted(),
            Event::CancelRequested {
                exclusive_interrupt_verified: false,
            },
        ),
    ] {
        assert_eq!(disclosure(&state, true, GRANT, NOW), Disclosure::NoResult);
    }
    let state = confirm_integrity(step(
        active(),
        end(TurnEnd::Completed {
            result_complete: false,
        }),
    ));
    assert_eq!(
        disclosure(&state, true, GRANT, NOW),
        Disclosure::ResultIncomplete
    );
    let state = step(
        state,
        Event::ResultRecovered {
            turn_id: "turn".into(),
        },
    );
    assert_eq!(disclosure(&state, true, GRANT, NOW), Disclosure::Allowed);
}

#[test]
fn late_mixing_blocks_repeat_disclosure_and_cannot_be_reversed() {
    let state = confirm_integrity(completed(active()));
    assert_eq!(disclosure(&state, true, GRANT, NOW), Disclosure::Allowed);
    let (state, actions) = transition(
        state,
        Event::ForeignInput {
            turn_id: "turn".into(),
        },
        NOW,
    );
    assert_eq!(actions, [Action::PurgeMixedOutput]);
    assert_eq!(state.outcome, Some(Outcome::Completed));
    assert_eq!(state.integrity, Integrity::MixedInput);
    let state = confirm_integrity(state);
    assert_eq!(state.integrity, Integrity::MixedInput);
    assert_eq!(
        disclosure(&state, true, GRANT, NOW),
        Disclosure::AdditionalInputDetected
    );
}

#[test]
fn approvals_are_a_set_and_replay_does_not_reset_deadlines() {
    let mut state = active();
    for id in [approval(1), approval(2), approval(1)] {
        state = step(
            state,
            Event::ApprovalOpened {
                id,
                turn_id: "turn".into(),
            },
        );
    }
    assert_eq!(state.approvals.len(), 2);
    assert_eq!(state.status, Status::WaitingApproval);
    let state = step(state, Event::ApprovalResolved { id: approval(1) });
    assert_eq!(state.status, Status::WaitingApproval);
    let state = transition(
        state,
        Event::ApprovalDeadlineExpired { id: approval(2) },
        NOW + APPROVAL_WINDOW,
    )
    .0;
    assert_eq!(state.status, Status::ApprovalExpired);
    let state = step(state, Event::ApprovalResolved { id: approval(2) });
    assert_eq!(state.status, Status::Running);
    let state = step(
        state,
        Event::ApprovalOpened {
            id: approval(2),
            turn_id: "turn".into(),
        },
    );
    assert_eq!(state.status, Status::Running);
    assert_eq!(
        step(state, Event::ApprovalResolved { id: approval(3) }).status,
        Status::Reconciling
    );
}

#[test]
fn queued_cancel_timeout_start_race_does_not_interrupt() {
    let requested = Event::CancelRequested {
        exclusive_interrupt_verified: false,
    };
    let (state, actions) = transition(dispatching(), requested, NOW);
    assert_eq!(actions, [Action::Reconcile]);
    let (state, actions) = transition(state, Event::QueueConfirmed("queue".into()), NOW);
    assert_eq!(
        actions,
        [Action::DeleteQueue {
            queue_id: "queue".into(),
            operation: 1
        }]
    );
    let state = step(state, Event::CancelTimeout { operation: 1 });
    assert_eq!(state.cancel, CancelState::Uncertain);
    let (state, actions) = transition(state, Event::TurnObserved("turn".into()), NOW);
    assert!(actions.is_empty());
    assert_eq!(state.cancel, CancelState::Superseded);
    assert_eq!(
        step(state, Event::QueueDeleted { operation: 1 }).phase,
        Phase::Active
    );
}

#[test]
fn queue_cancel_confirmation_and_rejection() {
    let state = step(
        queued(),
        Event::CancelRequested {
            exclusive_interrupt_verified: false,
        },
    );
    assert_eq!(
        step(state.clone(), Event::QueueDeleted { operation: 1 }).outcome,
        Some(Outcome::Cancelled)
    );
    let rejected = step(state, Event::CancelRejected { operation: 1 });
    assert_eq!(rejected.cancel, CancelState::Rejected);
    assert_eq!(rejected.status, Status::Queued);
}

#[test]
fn interrupt_intent_survives_approval_and_reconcile() {
    let state = confirm_integrity(active());
    let (state, actions) = transition(
        state,
        Event::CancelRequested {
            exclusive_interrupt_verified: true,
        },
        NOW,
    );
    assert_eq!(
        actions,
        [Action::Interrupt {
            turn_id: "turn".into(),
            operation: 1
        }]
    );
    let state = step(
        state,
        Event::ApprovalOpened {
            id: approval(1),
            turn_id: "turn".into(),
        },
    );
    let state = step(state, Event::Reconcile);
    assert_eq!(state.cancel, CancelState::Submitted);
    let rejected = step(state.clone(), Event::CancelRejected { operation: 1 });
    assert_eq!(rejected.cancel, CancelState::Rejected);
    let state = step(state, Event::CancelTimeout { operation: 1 });
    assert_eq!(state.cancel, CancelState::Uncertain);
    assert_eq!(completed(state.clone()).outcome, Some(Outcome::Completed));
    assert_eq!(
        step(
            state.clone(),
            end(TurnEnd::Interrupted {
                confirmed_cancel_operation: None
            })
        )
        .outcome,
        Some(Outcome::Interrupted)
    );
    assert_eq!(
        step(
            state,
            end(TurnEnd::Interrupted {
                confirmed_cancel_operation: Some(1)
            })
        )
        .outcome,
        Some(Outcome::Cancelled)
    );
}

#[test]
fn revoke_during_dispatching_reconciles_and_deduplicates_delete() {
    let state = step(
        dispatching(),
        Event::CancelRequested {
            exclusive_interrupt_verified: false,
        },
    );
    let pending = step(state, Event::Revoke);
    assert_eq!(pending.revocation, Revocation::CleanupPending);
    assert_eq!(
        disclosure(&pending, true, GRANT, NOW),
        Disclosure::RequestRevoked
    );
    let (state, actions) = transition(pending.clone(), Event::QueueConfirmed("queue".into()), NOW);
    assert_eq!(
        actions,
        [Action::DeleteQueue {
            queue_id: "queue".into(),
            operation: 1
        }]
    );
    assert!(
        transition(state.clone(), Event::QueueConfirmed("queue".into()), NOW)
            .1
            .is_empty()
    );
    let state = step(state, Event::QueueDeleted { operation: 1 });
    assert_eq!(state.revocation, Revocation::Revoked);
    let (state, actions) = transition(pending.clone(), Event::TurnObserved("turn".into()), NOW);
    assert_eq!(state.revocation, Revocation::Revoked);
    assert!(actions.is_empty());
    assert_eq!(completed(pending).revocation, Revocation::Revoked);
    let state = step(accepted(), Event::Revoke);
    assert_eq!(state.outcome, Some(Outcome::Cancelled));
    assert!(!state.dispatch_reserved);
}

fn submission(alias: &str) -> Submission<'_> {
    Submission {
        alias,
        message: "read-only test",
        conversation_handle: None,
        parent_request_id: None,
    }
}

#[test]
fn replay_uses_original_alias_and_thread_after_revocation_and_expiry() {
    let mut submissions = 0;
    let input = submission("test");
    assert_eq!(replay(None, "owner", "key", &input), Replay::New);
    let receipt = Receipt::new(
        "owner".into(),
        "key".into(),
        "request".into(),
        TargetIdentity {
            provider: "codex".into(),
            host: "agent-bridge".into(),
            requested_alias: "test".into(),
            thread_id: "old-thread".into(),
        },
        &input,
    );
    let state = step(accepted(), Event::RecheckAccepted);
    let state = step(state, Event::SubscriptionReady);
    let (state, actions) = transition(state, Event::ReserveDispatch, NOW);
    submissions += actions
        .iter()
        .filter(|action| **action == Action::SubmitMessage)
        .count();
    let state = step(confirm_integrity(completed(state)), Event::Revoke);

    // Replay has no resolver input, so alias deletion or rebinding cannot change the receipt.
    for grant in [Grant::Missing, GRANT, Grant::Current(8)] {
        match replay(Some(&receipt), "owner", "key", &input) {
            Replay::Existing("request") => {
                assert_eq!(
                    disclosure(&state, true, grant, NOW + CONTENT_RETENTION),
                    Disclosure::RequestRevoked
                );
            }
            Replay::New => submissions += 1,
            other => panic!("unexpected replay: {other:?}"),
        }
    }
    assert_eq!(submissions, 1);
    assert_eq!(
        replay(Some(&receipt), "owner", "key", &submission("other")),
        Replay::Conflict
    );
    let altered = Submission {
        message: "different",
        ..input
    };
    assert_eq!(
        replay(Some(&receipt), "owner", "key", &altered),
        Replay::Conflict
    );
    assert_eq!(
        replay(Some(&receipt), "another-owner", "key", &altered),
        Replay::New
    );
}

#[test]
fn terminal_pending_result_can_request_reconciliation_until_expiry() {
    let state = completed(active());
    let (unchanged, actions) = transition(state.clone(), Event::Reconcile, NOW);
    assert_eq!(unchanged, state);
    assert_eq!(actions, [Action::Reconcile]);
    assert!(
        transition(state.clone(), Event::Reconcile, NOW + CONTENT_RETENTION)
            .1
            .is_empty()
    );
    let revoked = step(state, Event::Revoke);
    assert!(transition(revoked, Event::Reconcile, NOW).1.is_empty());
}

#[test]
fn recovered_active_after_dispatch_cancel_does_not_interrupt() {
    let state = step(
        dispatching(),
        Event::CancelRequested {
            exclusive_interrupt_verified: false,
        },
    );
    let (state, actions) = transition(state, Event::TurnObserved("turn".into()), NOW);
    assert_eq!(state.phase, Phase::Active);
    assert_eq!(state.cancel, CancelState::Superseded);
    assert!(actions.is_empty());
}

#[test]
fn repeated_events_preserve_monotone_phase_and_terminal_outcome() {
    let events = [
        Event::ReserveDispatch,
        Event::Reconcile,
        Event::QueueConfirmed("queue".into()),
        Event::TurnObserved("turn".into()),
        Event::DispatchRejected,
        Event::NoMatch,
        end(TurnEnd::Failed),
        end(TurnEnd::Completed {
            result_complete: true,
        }),
        Event::Revoke,
    ];
    for offset in 0..events.len() {
        let mut state = dispatching();
        for event in events.iter().cycle().skip(offset).take(events.len() * 2) {
            let (next, actions) = transition(state.clone(), event.clone(), NOW);
            assert!(next.phase >= state.phase);
            if state.outcome.is_some() {
                assert_eq!(next.outcome, state.outcome);
            }
            assert!(!actions.contains(&Action::SubmitMessage));
            state = next;
        }
    }
}

fn reserved() -> Request {
    let mut r = Request::accepted(0, 1);
    for event in [
        Event::RecheckAccepted,
        Event::SubscriptionReady,
        Event::ReserveDispatch,
    ] {
        r = transition(r, event, 1).0;
    }
    assert_eq!(r.phase, Phase::Dispatching);
    r
}

#[test]
fn disproved_dispatch_ends_with_its_recorded_cause() {
    for (cause, outcome, reason, revocation) in [
        (
            Disproof::Cancelled,
            Outcome::Cancelled,
            None,
            Revocation::None,
        ),
        (
            Disproof::Revoked,
            Outcome::Cancelled,
            Some("request_revoked"),
            Revocation::Revoked,
        ),
        (
            Disproof::NotStarted,
            Outcome::Failed,
            Some("not_started"),
            Revocation::None,
        ),
    ] {
        let r = transition(reserved(), Event::DispatchDisproved(cause), 2).0;
        assert_eq!(r.outcome, Some(outcome));
        assert_eq!(r.reason.as_deref(), reason);
        assert_eq!(r.revocation, revocation);
        // A revocation stored first stays visible, whatever won the claim.
        let revoked = transition(reserved(), Event::Revoke, 2).0;
        assert_eq!(revoked.revocation, Revocation::CleanupPending);
        let r = transition(revoked, Event::DispatchDisproved(cause), 3).0;
        assert_eq!(r.phase, Phase::Terminal);
        assert_eq!(r.revocation, Revocation::Revoked);
    }
    let active = transition(reserved(), Event::TurnObserved("t".into()), 2).0;
    let after = transition(
        active.clone(),
        Event::DispatchDisproved(Disproof::Cancelled),
        3,
    )
    .0;
    assert_eq!(active, after);
}
