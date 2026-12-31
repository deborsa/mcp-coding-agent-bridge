# Codex

Install the official CLI and authenticate as runner. This adapter requires a compatible managed App Server with experimental JSON-RPC, rather than a simple CLI invocation. Confirm managed-daemon availability on the target version before deployment. Supply the actual executable and private socket directory. The broker checks directory and socket ownership, permissions, socket names, peer UID, executable and process arguments. It needs /proc and the same temporary directory namespace as the daemon. Never disable peer checks. A standalone CLI login alone does not establish compatibility.

Test model discovery, project and thread selection, effective sandbox and network policy, follow-up, disconnect and reconciliation with a disposable project.

## Verify the managed connection

Use the [official CLI installation guide](https://developers.openai.com/codex/cli/).
Run `codex login status` as the runner. Check the installed version's
`codex app-server --help` and managed service instructions. The peer must be
the actual Codex executable with both `app-server` and `--managed-daemon`
in its arguments. A launcher script, public TCP endpoint or arbitrary Unix
socket will fail the peer checks.

Use the [Codex example](../../examples/codex-only.json). Replace the sample
socket directory and UID with the values for the running service. As the runner,
set `SOCKET_DIRECTORY` and `CODEX_BINARY` to the exact absolute paths from
the provider block and run this before starting the broker.

```bash
/usr/local/bin/agent-bridge probe "$SOCKET_DIRECTORY" "$CODEX_BINARY" "$(id -u)"
```

Expect a loaded thread count. A count of zero leaves the queue RPC untested.
If the installed distribution lacks the required managed service, omit Codex.
