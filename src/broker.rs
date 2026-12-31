//! Broker-side grant and result authorization shared by gateway operations.
use crate::{
    Disclosure, Grant, Phase, Timestamp, disclosure,
    idempotency::TargetIdentity,
    storage::{Error as StorageError, Worker},
};
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    fs::{self, File},
    io::{self, Read},
    os::unix::fs::MetadataExt,
    path::Path,
};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionGrant {
    pub alias: String,
    pub provider: String,
    pub host: String,
    pub thread_id: String,
    pub generation: u64,
    pub enabled: bool,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Grants {
    pub sessions: Vec<SessionGrant>,
}

#[derive(Debug, Serialize)]
pub struct VisibleTarget<'a> {
    pub alias: &'a str,
    pub provider: &'a str,
    pub host: &'a str,
}

impl Grants {
    pub fn load(path: &Path) -> io::Result<Self> {
        let grants: Self = serde_json::from_slice(&read_root_file(path)?)?;
        grants.validate()?;
        Ok(grants)
    }

    fn validate(&self) -> io::Result<()> {
        let mut aliases = HashMap::new();
        let mut generations = HashMap::new();
        for grant in &self.sessions {
            if grant.provider != "codex"
                || grant.host != "agent-bridge"
                || grant.alias.is_empty()
                || grant.thread_id.is_empty()
                || grant.generation == 0
                || aliases.insert(&grant.alias, ()).is_some()
                || generations
                    .insert((&grant.thread_id, grant.generation), ())
                    .is_some()
            {
                return Err(io::ErrorKind::InvalidData.into());
            }
        }
        Ok(())
    }

    pub fn list(&self) -> impl Iterator<Item = VisibleTarget<'_>> {
        self.sessions
            .iter()
            .filter(|grant| grant.enabled)
            .map(|grant| VisibleTarget {
                alias: &grant.alias,
                provider: &grant.provider,
                host: &grant.host,
            })
    }

    pub fn current_grant(&self, target: &TargetIdentity) -> Grant {
        self.sessions
            .iter()
            .find(|grant| {
                grant.enabled
                    && grant.alias == target.requested_alias
                    && grant.thread_id == target.thread_id
                    && grant.provider == target.provider
                    && grant.host == target.host
            })
            .map(|grant| Grant::Current(grant.generation))
            .unwrap_or(Grant::Missing)
    }
}

pub(crate) fn read_root_file(path: &Path) -> io::Result<Vec<u8>> {
    let before = fs::symlink_metadata(path)?;
    if !before.is_file() || before.uid() != 0 || before.mode() & 0o022 != 0 {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    let file = File::open(path)?;
    let after = file.metadata()?;
    if !after.is_file()
        || after.uid() != 0
        || after.mode() & 0o022 != 0
        || before.ino() != after.ino()
        || before.dev() != after.dev()
    {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    let mut bytes = Vec::new();
    file.take(64 * 1024 + 1).read_to_end(&mut bytes)?;
    if bytes.len() > 64 * 1024 {
        return Err(io::ErrorKind::InvalidData.into());
    }
    Ok(bytes)
}

#[derive(Debug, Serialize)]
pub struct ResultView {
    pub request_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub conversation_handle: Option<String>,
    pub phase: Phase,
    pub status: crate::Status,
    pub outcome: Option<crate::Outcome>,
    pub disclosure: &'static str,
    pub reason: Option<&'static str>,
    pub result_available: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result: Option<String>,
}

pub async fn result_view(
    storage: &Worker,
    grants_path: &Path,
    authenticated_owner: String,
    request_id: String,
    now: Timestamp,
    include_content: bool,
) -> Result<Option<ResultView>, StorageError> {
    let grants_path = grants_path.to_owned();
    storage
        .call(move |store| {
            let Some(receipt) = store.receipt_by_request(&authenticated_owner, &request_id)? else {
                return Ok(None);
            };
            let Some(saved) = store.request(&request_id)? else {
                return Ok(None);
            };
            let state = saved.state;
            // Resolve by stored identity and generation on each read. A failed reload has no
            // fallback to a previously valid grant. Open the file as late as possible.
            let payload = if include_content {
                store.payloads(&request_id)?
            } else {
                None
            };
            let grant = Grants::load(&grants_path).map_or(Grant::Unknown, |grants| {
                grants.current_grant(&receipt.target)
            });
            let decision = disclosure(&state, true, grant, now);
            let result = if decision == Disclosure::Allowed {
                payload.and_then(|payload| payload.result)
            } else {
                None
            };
            let (disclosure, reason) = disclosure_fields(decision);
            Ok(Some(ResultView {
                request_id,
                conversation_handle: if matches!(grant, Grant::Current(g) if g == state.grant_generation) && state.revocation == crate::Revocation::None { receipt.conversation_handle } else { None },
                phase: state.phase,
                status: state.status,
                outcome: state.outcome,
                disclosure,
                reason,
                result_available: decision == Disclosure::Allowed,
                result,
            }))
        })
        .await
}

fn disclosure_fields(decision: Disclosure) -> (&'static str, Option<&'static str>) {
    use Disclosure::*;
    match decision {
        Allowed => ("allowed", None),
        Unauthorized => ("withheld", Some("unauthorized")),
        AuthorizationUnknown => ("withheld", Some("authorization_unknown")),
        RequestRevoked => ("withheld", Some("request_revoked")),
        GrantInvalid => ("withheld", Some("grant_invalid")),
        AdditionalInputDetected => ("withheld", Some("additional_input_detected")),
        ContentExpired => ("withheld", Some("content_expired")),
        Processing => ("pending", Some("processing")),
        NoResult => ("withheld", Some("no_result")),
        IntegrityVerificationIncomplete => ("pending", Some("integrity_verification_incomplete")),
        ResultIncomplete => ("pending", Some("result_incomplete")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn alias_rebinding_or_regeneration_cannot_authorize_old_thread_results() {
        let target = TargetIdentity {
            provider: "codex".into(),
            host: "agent-bridge".into(),
            requested_alias: "test".into(),
            thread_id: "original".into(),
        };
        let mut grants = Grants {
            sessions: vec![SessionGrant {
                alias: "test".into(),
                provider: "codex".into(),
                host: "agent-bridge".into(),
                thread_id: "original".into(),
                generation: 1,
                enabled: true,
            }],
        };
        assert_eq!(grants.current_grant(&target), Grant::Current(1));
        grants.sessions[0].generation = 2;
        assert_eq!(grants.current_grant(&target), Grant::Current(2));
        grants.sessions[0].thread_id = "new".into();
        assert_eq!(grants.current_grant(&target), Grant::Missing);
        grants.sessions[0].enabled = false;
        assert_eq!(grants.list().count(), 0);
    }
}
