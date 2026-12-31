use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

pub struct Submission<'a> {
    pub alias: &'a str,
    pub message: &'a str,
    pub conversation_handle: Option<&'a str>,
    pub parent_request_id: Option<&'a str>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TargetIdentity {
    pub provider: String,
    pub host: String,
    pub requested_alias: String,
    pub thread_id: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Receipt {
    pub owner_id: String,
    pub idempotency_key: String,
    pub request_id: String,
    pub target: TargetIdentity,
    #[serde(default)]
    pub conversation_handle: Option<String>,
    #[serde(default)]
    pub job: Option<Job>,
    pub(crate) scheme: u8,
    digest: [u8; 32],
}

#[derive(Debug, PartialEq, Eq)]
pub enum Replay<'a> {
    New,
    Existing(&'a str),
    Conflict,
}

impl Receipt {
    pub fn new(
        owner_id: String,
        idempotency_key: String,
        request_id: String,
        target: TargetIdentity,
        submission: &Submission<'_>,
    ) -> Self {
        let digest = fingerprint(&target, submission, 3, b"mcp-job/submission/v3");
        Self {
            owner_id,
            idempotency_key,
            request_id,
            target,
            conversation_handle: submission.conversation_handle.map(str::to_owned),
            job: None,
            scheme: 3,
            digest,
        }
    }
}

/// Look up the authenticated owner's key before resolving a target or checking its grant.
/// The caller must persist a new receipt atomically with acceptance.
pub fn replay<'a>(
    existing: Option<&'a Receipt>,
    owner: &str,
    key: &str,
    submission: &Submission<'_>,
) -> Replay<'a> {
    let Some(receipt) = existing.filter(|r| r.owner_id == owner && r.idempotency_key == key) else {
        return Replay::New;
    };
    if receipt.scheme == 3
        && receipt.target.requested_alias == submission.alias
        && receipt.digest == fingerprint(&receipt.target, submission, 3, b"mcp-job/submission/v3")
    {
        Replay::Existing(&receipt.request_id)
    } else {
        Replay::Conflict
    }
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Legacy {
    pub v1_domain: String,
    pub v2_domain: String,
    pub codex_agent_alias: String,
}

impl Receipt {
    pub(crate) fn matches_legacy(&self, input: &Submission<'_>, cfg: &Legacy) -> bool {
        let domain = match self.scheme {
            1 => &cfg.v1_domain,
            2 => &cfg.v2_domain,
            _ => return false,
        };
        !domain.is_empty()
            && self.target.requested_alias == input.alias
            && self.digest == fingerprint(&self.target, input, self.scheme, domain.as_bytes())
    }
}
fn fingerprint(
    target: &TargetIdentity,
    submission: &Submission<'_>,
    scheme: u8,
    domain: &[u8],
) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(domain);
    if scheme != 1 {
        hash.update((submission.alias.len() as u64).to_be_bytes());
        hash.update(submission.alias);
        hash.update(submission.message);
        return hash.finalize().into();
    }

    for field in [
        Some(target.provider.as_str()),
        Some(target.host.as_str()),
        Some(target.thread_id.as_str()),
        Some(submission.message),
        submission.conversation_handle,
        submission.parent_request_id,
    ] {
        match field {
            Some(value) => {
                hash.update([1]);
                hash.update((value.len() as u64).to_be_bytes());
                hash.update(value.as_bytes());
            }
            None => hash.update([0]),
        }
    }
    hash.finalize().into()
}

#[derive(Clone, Debug, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct Job {
    pub start_effort: Option<String>,
    pub cwd: Option<String>,
    pub project_id: Option<String>,
    pub model: Option<String>,
    pub profile: Option<crate::gateway::Permissions>,
    pub confirmation_until: Option<u64>,
    pub approved: bool,
    pub generation: Option<u64>,
    pub creating: bool,
    pub updating: bool,
    pub changed: bool,
    /// Unit-based agents (Claude, Antigravity): the thread has no completed transcript yet.
    pub new_session: bool,
    /// Antigravity only: remains true after init binding so recovery enforces single-turn integrity.
    pub created_by_bridge: bool,
    /// Shown with the result, for example after a parallel session.
    pub warning: Option<String>,
    pub error: Option<String>,
}

#[test]
fn legacy_domains_and_options_are_bound() {
    let cfg = Legacy {
        v1_domain: "old1".into(),
        v2_domain: "old2".into(),
        codex_agent_alias: "test".into(),
    };
    let input = Submission {
        alias: "test",
        message: "task",
        conversation_handle: None,
        parent_request_id: None,
    };
    let target = TargetIdentity {
        provider: "codex-v2".into(),
        host: "local".into(),
        requested_alias: "test".into(),
        thread_id: "abc".into(),
    };
    let mut r = Receipt::new("owner".into(), "key".into(), "id".into(), target, &input);
    for (scheme, domain) in [(1, b"old1"), (2, b"old2")] {
        r.scheme = scheme;
        r.digest = fingerprint(&r.target, &input, scheme, domain);
        assert!(r.matches_legacy(&input, &cfg));
        assert!(!r.matches_legacy(
            &Submission {
                message: "different",
                ..input
            },
            &cfg
        ));
        assert!(!r.matches_legacy(
            &Submission {
                alias: "different",
                ..input
            },
            &cfg
        ));
        assert_eq!(replay(Some(&r), "owner", "key", &input), Replay::Conflict);
    }
}
