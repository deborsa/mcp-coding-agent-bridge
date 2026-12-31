pub mod admin;
pub mod antigravity;
pub mod broker;
mod catalog;
pub mod claude;
pub mod codex;
pub mod gateway;
pub mod idempotency;
pub mod ipc;
pub mod live_check;
mod progress;
pub mod service;
pub mod storage;

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Seconds on a caller-supplied timeline.
pub type Timestamp = u64;
pub const DISPATCH_WINDOW: u64 = 900;
pub const APPROVAL_WINDOW: u64 = 1800;
pub const CONTENT_RETENTION: u64 = 7 * 24 * 60 * 60;

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Phase {
    Accepted,
    Dispatching,
    Queued,
    Active,
    Terminal,
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
pub enum Status {
    Pending,
    Subscribing,
    Submitting,
    Queued,
    Blocked(BlockReason),
    Running,
    WaitingApproval,
    ApprovalExpired,
    Reconciling,
    DeliveryUnknown,
    OutcomeUnknown,
    Finished,
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
pub enum BlockReason {
    ProviderUnavailable,
    TargetNotReady,
    ForeignQueue,
    PausedQueue,
    PossiblePause,
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    Completed,
    Failed,
    Cancelled,
    Interrupted,
    Lost,
    Closed,
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
pub enum Integrity {
    Unknown,
    Exclusive,
    MixedInput,
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
pub enum Revocation {
    None,
    CleanupPending,
    Revoked,
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
pub enum CancelState {
    None,
    Requested,
    Submitted,
    Confirmed,
    Rejected,
    Uncertain,
    Superseded,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub enum CancelTarget {
    Queue(String),
    Turn(String),
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum RpcId {
    Number(i64),
    Text(String),
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ApprovalId {
    pub daemon_generation: u64,
    pub request_id: RpcId,
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
pub struct Approval {
    pub deadline: Timestamp,
    pub expired: bool,
    pub resolved: bool,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct Request {
    pub phase: Phase,
    pub status: Status,
    pub outcome: Option<Outcome>,
    pub dispatch_deadline: Timestamp,
    pub dispatch_reserved: bool,
    pub subscription_ready: bool,
    pub grant_generation: u64,
    pub revocation: Revocation,
    pub revoked_at: Option<Timestamp>,
    pub cancel: CancelState,
    pub cancel_target: Option<CancelTarget>,
    pub cancel_operation: Option<u64>,
    pub queue_id: Option<String>,
    pub turn_id: Option<String>,
    pub approvals: BTreeMap<ApprovalId, Approval>,
    pub integrity: Integrity,
    pub result_complete: bool,
    pub content_deadline: Option<Timestamp>,
    pub reason: Option<String>,
}

impl Request {
    pub fn accepted(now: Timestamp, grant_generation: u64) -> Self {
        Self {
            phase: Phase::Accepted,
            status: Status::Pending,
            outcome: None,
            dispatch_deadline: now.saturating_add(DISPATCH_WINDOW),
            dispatch_reserved: false,
            subscription_ready: false,
            grant_generation,
            revocation: Revocation::None,
            revoked_at: None,
            cancel: CancelState::None,
            cancel_target: None,
            cancel_operation: None,
            queue_id: None,
            turn_id: None,
            approvals: BTreeMap::new(),
            integrity: Integrity::Unknown,
            result_complete: false,
            content_deadline: None,
            reason: None,
        }
    }

    fn finish(&mut self, outcome: Outcome, now: Timestamp) {
        self.phase = Phase::Terminal;
        self.status = Status::Finished;
        self.outcome = Some(outcome);
        self.content_deadline = Some(now.saturating_add(CONTENT_RETENTION));
        if self.revocation == Revocation::CleanupPending {
            self.revocation = Revocation::Revoked;
        }
        if matches!(
            self.cancel,
            CancelState::Requested | CancelState::Submitted | CancelState::Uncertain
        ) {
            self.cancel = CancelState::Superseded;
        }
    }

    fn approval_status(&mut self) {
        if self
            .approvals
            .values()
            .any(|request| !request.resolved && request.expired)
        {
            self.status = Status::ApprovalExpired;
        } else if self.approvals.values().any(|request| !request.resolved) {
            self.status = Status::WaitingApproval;
        } else {
            self.status = Status::Running;
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Grant {
    Unknown,
    Missing,
    Current(u64),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Disclosure {
    Unauthorized,
    AuthorizationUnknown,
    RequestRevoked,
    GrantInvalid,
    AdditionalInputDetected,
    ContentExpired,
    Processing,
    NoResult,
    IntegrityVerificationIncomplete,
    ResultIncomplete,
    Allowed,
}

pub fn disclosure(
    request: &Request,
    owner_authorized: bool,
    grant: Grant,
    now: Timestamp,
) -> Disclosure {
    use Disclosure::*;
    if !owner_authorized {
        Unauthorized
    } else if grant == Grant::Unknown {
        AuthorizationUnknown
    } else if request.revocation != Revocation::None {
        RequestRevoked
    } else if grant != Grant::Current(request.grant_generation) {
        GrantInvalid
    } else if request.integrity == Integrity::MixedInput {
        AdditionalInputDetected
    } else if request
        .content_deadline
        .is_some_and(|deadline| now >= deadline)
    {
        ContentExpired
    } else if request.phase != Phase::Terminal {
        Processing
    } else if request.outcome != Some(Outcome::Completed) {
        NoResult
    } else if request.integrity == Integrity::Unknown {
        IntegrityVerificationIncomplete
    } else if !request.result_complete {
        ResultIncomplete
    } else {
        Allowed
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Event {
    Reject(String),
    RecheckAccepted,
    Blocked(BlockReason),
    SubscriptionReady,
    SubscriptionLost,
    DispatchDeadlineExpired,
    ReserveDispatch,
    QueueConfirmed(String),
    DispatchRejected,
    /// The reserved turn provably never ran and can never run.
    DispatchDisproved(Disproof),
    DispatchTimeout,
    Reconcile,
    NoMatch,
    TurnObserved(String),
    TurnEnded {
        turn_id: String,
        end: TurnEnd,
    },
    ResultRecovered {
        turn_id: String,
    },
    IntegrityConfirmed {
        turn_id: String,
    },
    ForeignInput {
        turn_id: String,
    },
    ApprovalOpened {
        id: ApprovalId,
        turn_id: String,
    },
    ApprovalResolved {
        id: ApprovalId,
    },
    ApprovalDeadlineExpired {
        id: ApprovalId,
    },
    CancelRequested {
        exclusive_interrupt_verified: bool,
    },
    CancelRejected {
        operation: u64,
    },
    CancelTimeout {
        operation: u64,
    },
    QueueDeleted {
        operation: u64,
    },
    Revoke,
    MarkLost {
        reason: String,
    },
    Close {
        reason: String,
    },
}

/// Why a reserved launch was disarmed. Part of the durable claim.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Disproof {
    Cancelled,
    Revoked,
    NotStarted,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TurnEnd {
    Completed {
        result_complete: bool,
    },
    Failed,
    FailedWith(String),
    Interrupted {
        confirmed_cancel_operation: Option<u64>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Action {
    CheckSubscription,
    SubmitMessage,
    Reconcile,
    DeleteQueue { queue_id: String, operation: u64 },
    Interrupt { turn_id: String, operation: u64 },
    PurgeMixedOutput,
    Diagnostic(&'static str),
}

/// Events carry observations already scoped to this request by the adapter.
/// Persist the returned state before executing any returned action.
pub fn transition(mut request: Request, event: Event, now: Timestamp) -> (Request, Vec<Action>) {
    let mut actions = Vec::new();
    if request.phase == Phase::Accepted && now >= request.dispatch_deadline {
        request.reason = Some("expired".into());
        request.finish(Outcome::Cancelled, now);
    }

    match event {
        Event::ForeignInput { turn_id } if request.turn_id.as_ref() == Some(&turn_id) => {
            if request.integrity != Integrity::MixedInput {
                request.integrity = Integrity::MixedInput;
                request.result_complete = false;
                actions.push(Action::PurgeMixedOutput);
            }
        }
        Event::IntegrityConfirmed { turn_id }
            if request.turn_id.as_ref() == Some(&turn_id)
                && request.integrity != Integrity::MixedInput =>
        {
            request.integrity = Integrity::Exclusive;
        }
        Event::ResultRecovered { turn_id }
            if request.turn_id.as_ref() == Some(&turn_id)
                && request.integrity != Integrity::MixedInput =>
        {
            if request.outcome == Some(Outcome::Completed) {
                request.result_complete = true;
            }
        }
        Event::Revoke => revoke(&mut request, now, &mut actions),
        Event::Reconcile
            if request.phase == Phase::Terminal
                && request.outcome == Some(Outcome::Completed)
                && request.revocation == Revocation::None
                && request.integrity != Integrity::MixedInput
                && (request.integrity == Integrity::Unknown || !request.result_complete)
                && request
                    .content_deadline
                    .is_some_and(|deadline| now < deadline) =>
        {
            actions.push(Action::Reconcile);
        }
        _ if request.phase == Phase::Terminal => {}
        Event::Reject(reason) if request.phase == Phase::Accepted => {
            request.reason = Some(reason);
            request.finish(Outcome::Failed, now);
        }
        Event::RecheckAccepted if request.phase == Phase::Accepted => {
            request.status = Status::Subscribing;
            request.subscription_ready = false;
            actions.push(Action::CheckSubscription);
        }
        Event::SubscriptionReady
            if request.phase == Phase::Accepted && request.status == Status::Subscribing =>
        {
            request.subscription_ready = true;
            request.status = Status::Pending;
        }
        Event::SubscriptionLost if request.phase == Phase::Accepted => {
            request.subscription_ready = false;
            request.status = Status::Pending;
        }
        Event::Blocked(reason)
            if request.phase == Phase::Accepted || request.phase == Phase::Queued =>
        {
            request.subscription_ready = false;
            request.status = Status::Blocked(reason);
        }
        Event::ReserveDispatch
            if request.phase == Phase::Accepted
                && request.subscription_ready
                && request.revocation == Revocation::None =>
        {
            request.dispatch_reserved = true;
            request.phase = Phase::Dispatching;
            request.status = Status::Submitting;
            actions.push(Action::SubmitMessage);
        }
        Event::QueueConfirmed(id)
            if matches!(
                request.phase,
                Phase::Dispatching | Phase::Queued | Phase::Active
            ) =>
        {
            if request.queue_id.as_ref().is_some_and(|known| known != &id) {
                actions.push(Action::Diagnostic("conflicting_queue_id"));
            } else {
                request.queue_id = Some(id);
                if request.phase != Phase::Active {
                    if request.phase != Phase::Queued
                        || !matches!(request.status, Status::Blocked(_))
                    {
                        request.status = Status::Queued;
                    }
                    request.phase = Phase::Queued;
                    maybe_delete(&mut request, &mut actions);
                }
            }
        }
        Event::DispatchRejected if request.phase == Phase::Dispatching => {
            request.finish(Outcome::Failed, now)
        }
        Event::DispatchDisproved(cause) if request.phase == Phase::Dispatching => {
            let outcome = match cause {
                Disproof::NotStarted => {
                    request.reason = Some("not_started".into());
                    Outcome::Failed
                }
                Disproof::Cancelled => {
                    request.cancel = CancelState::Confirmed;
                    Outcome::Cancelled
                }
                Disproof::Revoked => {
                    request.reason = Some("request_revoked".into());
                    request.revocation = Revocation::Revoked;
                    request.revoked_at.get_or_insert(now);
                    Outcome::Cancelled
                }
            };
            request.finish(outcome, now);
        }
        Event::DispatchRejected if request.phase > Phase::Dispatching => {
            actions.push(Action::Diagnostic("late_dispatch_rejection"));
        }
        Event::DispatchTimeout if request.phase == Phase::Dispatching => {
            reconcile(&mut request, &mut actions)
        }
        Event::Reconcile if request.phase == Phase::Accepted => {
            request.subscription_ready = false;
            request.status = Status::Subscribing;
            actions.push(Action::CheckSubscription);
        }
        Event::Reconcile if request.phase > Phase::Accepted => {
            reconcile(&mut request, &mut actions)
        }
        Event::NoMatch if request.phase > Phase::Accepted => {
            request.status = if request.phase == Phase::Active {
                Status::OutcomeUnknown
            } else {
                Status::DeliveryUnknown
            };
        }
        Event::TurnObserved(id) if bind_turn(&mut request, &id, &mut actions) => {
            request.approval_status();
        }
        Event::TurnEnded { turn_id, end } if bind_turn(&mut request, &turn_id, &mut actions) => {
            let outcome = match end {
                TurnEnd::Completed { result_complete } => {
                    request.result_complete =
                        result_complete && request.integrity != Integrity::MixedInput;
                    Outcome::Completed
                }
                TurnEnd::Failed => Outcome::Failed,
                TurnEnd::FailedWith(reason) => {
                    request.reason = Some(reason);
                    Outcome::Failed
                }
                TurnEnd::Interrupted {
                    confirmed_cancel_operation,
                } if confirmed_cancel_operation.is_some()
                    && confirmed_cancel_operation == request.cancel_operation
                    && request.cancel_target == Some(CancelTarget::Turn(turn_id)) =>
                {
                    request.cancel = CancelState::Confirmed;
                    Outcome::Cancelled
                }
                TurnEnd::Interrupted { .. } => Outcome::Interrupted,
            };
            request.finish(outcome, now);
        }
        Event::ApprovalOpened { id, turn_id } if request.turn_id.as_ref() == Some(&turn_id) => {
            request.approvals.entry(id).or_insert(Approval {
                deadline: now.saturating_add(APPROVAL_WINDOW),
                expired: false,
                resolved: false,
            });
            update_approvals(&mut request);
        }
        Event::ApprovalResolved { id } => match request.approvals.get_mut(&id) {
            Some(approval) => {
                approval.resolved = true;
                update_approvals(&mut request);
            }
            None if request.phase == Phase::Active => reconcile(&mut request, &mut actions),
            None => {}
        },
        Event::ApprovalDeadlineExpired { id } => {
            if let Some(approval) = request.approvals.get_mut(&id)
                && !approval.resolved
                && now >= approval.deadline
            {
                approval.expired = true;
                update_approvals(&mut request);
            }
        }
        Event::CancelRequested {
            exclusive_interrupt_verified,
        } => {
            request_cancel(
                &mut request,
                exclusive_interrupt_verified,
                now,
                &mut actions,
            );
        }
        Event::CancelRejected { operation } if current_cancel(&request, operation) => {
            request.cancel = CancelState::Rejected;
        }
        Event::CancelTimeout { operation } if current_cancel(&request, operation) => {
            request.cancel = CancelState::Uncertain;
            reconcile(&mut request, &mut actions);
        }
        Event::QueueDeleted { operation }
            if current_cancel(&request, operation)
                && matches!(request.cancel_target, Some(CancelTarget::Queue(_)))
                && request.phase == Phase::Queued =>
        {
            request.cancel = CancelState::Confirmed;
            request.finish(Outcome::Cancelled, now);
        }
        Event::MarkLost { reason } if is_uncertain(&request) && !reason.trim().is_empty() => {
            request.reason = Some(reason);
            request.finish(Outcome::Lost, now);
        }
        Event::Close { reason } if is_uncertain(&request) && !reason.trim().is_empty() => {
            request.reason = Some(reason);
            request.finish(Outcome::Closed, now);
        }
        _ => {}
    }

    (request, actions)
}

fn is_uncertain(request: &Request) -> bool {
    matches!(
        request.status,
        Status::DeliveryUnknown | Status::OutcomeUnknown
    )
}

fn reconcile(request: &mut Request, actions: &mut Vec<Action>) {
    if request.status != Status::Reconciling {
        request.status = Status::Reconciling;
        actions.push(Action::Reconcile);
    }
}

fn update_approvals(request: &mut Request) {
    if request.phase == Phase::Active
        && !matches!(request.status, Status::Reconciling | Status::OutcomeUnknown)
    {
        request.approval_status();
    }
}

fn bind_turn(request: &mut Request, id: &str, actions: &mut Vec<Action>) -> bool {
    if request.phase < Phase::Dispatching {
        return false;
    }
    if request.turn_id.as_deref().is_some_and(|known| known != id) {
        actions.push(Action::Diagnostic("conflicting_turn_id"));
        return false;
    }
    request.turn_id = Some(id.into());
    request.phase = Phase::Active;
    if request.revocation == Revocation::CleanupPending {
        request.revocation = Revocation::Revoked;
    }
    if request.cancel == CancelState::Requested
        || (matches!(
            request.cancel,
            CancelState::Submitted | CancelState::Uncertain
        ) && matches!(request.cancel_target, Some(CancelTarget::Queue(_))))
    {
        request.cancel = CancelState::Superseded;
    }
    true
}

fn current_cancel(request: &Request, operation: u64) -> bool {
    request.cancel_operation == Some(operation)
        && matches!(
            request.cancel,
            CancelState::Submitted | CancelState::Uncertain
        )
}

fn maybe_delete(request: &mut Request, actions: &mut Vec<Action>) {
    let Some(queue_id) = request.queue_id.clone() else {
        return;
    };
    if request.cancel == CancelState::Requested
        || (request.cancel == CancelState::None && request.revocation == Revocation::CleanupPending)
    {
        submit_cancel(request, CancelTarget::Queue(queue_id), actions);
    }
}

fn submit_cancel(request: &mut Request, target: CancelTarget, actions: &mut Vec<Action>) {
    let Some(operation) = request.cancel_operation.unwrap_or(0).checked_add(1) else {
        actions.push(Action::Diagnostic("cancel_operation_limit"));
        return;
    };
    request.cancel = CancelState::Submitted;
    request.cancel_operation = Some(operation);
    actions.push(match &target {
        CancelTarget::Queue(queue_id) => Action::DeleteQueue {
            queue_id: queue_id.clone(),
            operation,
        },
        CancelTarget::Turn(turn_id) => Action::Interrupt {
            turn_id: turn_id.clone(),
            operation,
        },
    });
    request.cancel_target = Some(target);
}

fn request_cancel(
    request: &mut Request,
    exclusive: bool,
    now: Timestamp,
    actions: &mut Vec<Action>,
) {
    if matches!(
        request.cancel,
        CancelState::Requested | CancelState::Submitted | CancelState::Uncertain
    ) {
        return;
    }
    if is_uncertain(request) {
        actions.push(Action::Diagnostic("cancel_requires_reconciliation"));
        return;
    }
    match request.phase {
        Phase::Accepted => {
            request.cancel = CancelState::Confirmed;
            request.finish(Outcome::Cancelled, now);
        }
        Phase::Dispatching => {
            request.cancel = CancelState::Requested;
            reconcile(request, actions);
        }
        Phase::Queued if matches!(request.status, Status::Queued | Status::Blocked(_)) => {
            request.cancel = CancelState::Requested;
            maybe_delete(request, actions);
        }
        Phase::Active
            if exclusive
                && request.revocation == Revocation::None
                && request.integrity == Integrity::Exclusive
                && matches!(
                    request.status,
                    Status::Running | Status::WaitingApproval | Status::ApprovalExpired
                ) =>
        {
            if let Some(id) = request.turn_id.clone() {
                submit_cancel(request, CancelTarget::Turn(id), actions);
            }
        }
        _ => actions.push(Action::Diagnostic("unsafe_cancel")),
    }
}

fn revoke(request: &mut Request, now: Timestamp, actions: &mut Vec<Action>) {
    if request.revocation != Revocation::None {
        return;
    }
    request.revoked_at = Some(now);
    request.revocation = Revocation::Revoked;
    match request.phase {
        Phase::Accepted => {
            request.reason = Some("request_revoked".into());
            request.finish(Outcome::Cancelled, now);
        }
        Phase::Dispatching => {
            request.revocation = Revocation::CleanupPending;
            reconcile(request, actions);
        }
        Phase::Queued => {
            request.revocation = Revocation::CleanupPending;
            if matches!(request.status, Status::Queued | Status::Blocked(_)) {
                maybe_delete(request, actions);
            } else {
                reconcile(request, actions);
            }
        }
        Phase::Active | Phase::Terminal => {}
    }
}

mod workspace;
