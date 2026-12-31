# Configuration and recovery

Set a stable owner identifier and separate nonzero gateway_uid and agent_uid. Use canonical, disjoint projects_root and standalone_root paths and keep the database and jobs outside them. Enable each provider explicitly. See the four JSON examples. Drain work before disabling a provider. Configuration validation permits zero providers for setup. The broker requires at least one.

Use agent-bridge config validate FILE for syntax and path policy and agent-bridge doctor FILE for limited local prerequisite checks. Neither starts model requests. Check actual credentials and sandbox enforcement separately.

## Configuration reference

Start from [Codex](../examples/codex-only.json), [Claude Code](../examples/claude-only.json), [Antigravity](../examples/antigravity-only.json) or [all three](../examples/all-providers.json). Replace the sample UIDs and paths. Unknown fields fail validation.

| Setting | Meaning |
| --- | --- |
| `owner` | Stable local identity for stored requests. Keep it unchanged on upgrades. |
| `gateway_uid`, `agent_uid` | Numeric client and runner accounts. Both must be non-root and distinct. |
| `database` | Absolute SQLite path in a private runner-owned directory. |
| `projects_root`, `standalone_root` | Existing canonical directories for named projects and independent work. |
| `providers` | Omit unused providers. Each enabled entry needs `enabled: true` and an absolute binary path. |
| `trusted_owner_full_access` | Automatic elevated grants. Leave false for local review of requests. |
| `progress_text` | Allow provisional assistant text before integrity checks. Defaults to false. |
| `long_wait` | Permit extended synchronous waits for progress-aware callers. Defaults to false. |
| `legacy_fingerprints` | Compatibility data for a rehearsed migration only. Omit on fresh installations. |

Codex needs a private `socket_directory`. Claude Code and Antigravity each need a separate private `jobs` directory. Their `max_parallel` defaults to 4 and `runtime_max` to 21600 seconds. Credential lifetime can shorten a turn. Antigravity also requires an explicit `use_g1_credits` choice.

Use `read_only` for reviews. Request `workspace_write` only for authorized changes. Treat `full_access` as access to the runner account. Confirm the effective profile on every follow-up. Stopping a client or revoking a grant cannot reverse earlier actions.

## Tool reference

- agent_threads lists visible conversations for one agent.
- agent_projects finds accessible workspaces.
- agent_models lists models and reasoning settings. Discovery does not guarantee that a login can run a turn.
- agent_send requires an agent, message, fresh idempotency key and explicit null or existing thread ID. Specify read_only for reviews. Permissions and model selections can persist.
- agent_result takes either request_id or idempotency_key. Use progress_cursor for progress and numeric cursor for paginated results. Wait up to 45 seconds. A timeout does not cancel the job.
- agent_cancel requests cancellation of pending work. Active turns cannot be interrupted remotely.

## Local administration

Run agent-bridge admin as root with approvals list, approvals show ID, approvals approve ID, approvals reject ID, grants list, grants revoke --agent AGENT THREAD, requests list, requests show ID or requests reconcile ID. Inspect state before acting. Never resubmit an uncertain delivery with a new key. Restore the original adapter for unresolved requests. Revocation, expiry and incomplete integrity checks can withhold results.

## Upgrade

Stop ingress, drain jobs, reconcile ambiguous outcomes and stop socket activation and the broker. Save units, configuration and a consistent SQLite backup using the SQLite backup API. Test restoration offline. Schema 6 upgrades prior receipts. Rehearse on an isolated copy with no live providers. Preserve the owner, key space, grant generations and revocations. The old executable cannot open schema 6. Restore only before any new writes. After new writes freeze ingress and reconcile all changes before any rollback. Prefer a forward fix.
