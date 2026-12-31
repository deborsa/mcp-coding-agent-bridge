# Install a single-provider bridge on Linux

This walkthrough uses Debian 13, systemd 257 or newer and Claude Code. A local
stdio client needs no domain, proxy or cloud registration with the bridge.
Use a fresh host with a running system manager. Allow one trusted owner only.
Read [Security](../SECURITY.md) before connecting a client.

Use Bash. Run administrator blocks as root and build blocks as a normal user.
Run each block from the repository root unless specified. Stop on any error.
An agent performing setup should present the accounts and paths to the owner,
leave interactive logins to them and obtain approval before billable requests.
For an existing installation, [back up and plan the upgrade](operations.md)
instead of using these first-install commands.

| Role | Responsibility |
| --- | --- |
| Builder | Compile and test a reviewed checkout without root privileges |
| Root | Install files, manage units and approve elevated access |
| Runner | Own the workspace, provider login and private job state |
| Gateway | Connect one trusted MCP client to the broker socket |

## 1. Check the host and install prerequisites (root)

```bash
set -eu
systemctl --version
test "$(systemctl --version | awk 'NR==1 {print $2}')" -ge 257
test -d /run/systemd/system
apt-get update
apt-get install -y git curl ca-certificates build-essential pkg-config libsqlite3-dev bubblewrap socat dbus-user-session python3
```

## 2. Build and test (normal user)

Install [Rust with rustup](https://rustup.rs/) and open a new shell. If you already
cloned the repository, skip the first two commands and enter that checkout.

```bash
git clone https://github.com/deborsa/mcp-coding-agent-bridge.git
cd mcp-coding-agent-bridge
set -eu
rustup toolchain install 1.101.0 --profile minimal --component rustfmt,clippy
export RUSTUP_TOOLCHAIN=1.101.0
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
cargo build --release --locked
python3 scripts/check-project.py
python3 scripts/test-config.py target/release/agent-bridge
python3 scripts/test-mcp.py target/release/agent-bridge
```

The configuration test deliberately rejects invalid input. The final test
checks a simulated broker. Neither test sends a model request.

## 3. Create isolated accounts and install the binary (root)

Use a trusted, reviewed build. The following block stops before installation
if the command, accounts, groups, paths or local units already exist. Inspect
conflicts manually. Never add either service account to privileged groups.

```bash
set -eu
for account in runner gateway; do
  if getent passwd "$account" || getent group "$account"; then
    echo "Existing account or group: $account" >&2
    exit 1
  fi
done
if command -v agent-bridge; then exit 1; fi
for path in /usr/local/bin/agent-bridge /home/runner /home/gateway /etc/agent-bridge /var/lib/agent-bridge /srv/workspaces /etc/systemd/system/agent-bridge-*; do
  if [ -e "$path" ] || [ -L "$path" ]; then echo "Already exists: $path" >&2; exit 1; fi
done
install -o root -g root -m 0755 target/release/agent-bridge /usr/local/bin/agent-bridge
useradd --create-home --user-group --shell /bin/bash runner
useradd --system --user-group --create-home --shell /usr/sbin/nologin gateway
loginctl enable-linger runner
install -d -o root -g runner -m 0750 /etc/agent-bridge
install -d -o runner -g runner -m 0700 /var/lib/agent-bridge{,/jobs,/jobs/claude}
install -d -o runner -g runner -m 0700 /srv/workspaces/{projects,standalone,projects/demo}
runuser -u runner -- sh -c 'echo "Bridge demo project" > /srv/workspaces/projects/demo/README.md'
```

## 4. Sign in (owner, as runner)

Start a login shell with `runuser -l runner` as root. Follow the
[official Claude Code setup](https://code.claude.com/docs/en/setup).
For a native install, confirm these commands from the runner's home directory.

```bash
export PATH="$HOME/.local/bin:$PATH"
command -v claude
claude --version
claude auth login
claude auth status
```

Expect a signed-in account. Keep login codes and credentials private.
Check [Claude prerequisites](providers/claude.md), including file-backed
credentials. Exit the runner shell with `exit` and return to the checkout.

## 5. Generate configuration and start services (root)

Set `CLAUDE_BIN` to the absolute path printed above. Keep the stable launcher
path when the installer uses a symlink.

```bash
set -eu
export CLAUDE_BIN=/home/runner/.local/bin/claude
runuser -u runner -- test -x "$CLAUDE_BIN"
python3 - <<'PY'
import json, os, pwd
from pathlib import Path
config = json.loads(Path("examples/claude-only.json").read_text())
runner = pwd.getpwnam("runner")
config.update(agent_uid=runner.pw_uid, gateway_uid=pwd.getpwnam("gateway").pw_uid)
config["providers"]["claude"]["binary"] = os.environ["CLAUDE_BIN"]
os.umask(0o077)
with open("/etc/agent-bridge/broker.json", "x") as out:
    json.dump(config, out, indent=2)
    out.write("\n")
    os.fchown(out.fileno(), 0, runner.pw_gid)
    os.fchmod(out.fileno(), 0o640)
PY
cfg=/etc/agent-bridge/broker.json
runuser -u runner -- /usr/local/bin/agent-bridge config validate "$cfg"
runuser -u runner -- /usr/local/bin/agent-bridge doctor "$cfg"
systemd-analyze verify deployment/agent-bridge-*
install -o root -g root -m 0644 deployment/agent-bridge-* /etc/systemd/system/
systemctl daemon-reload
systemctl enable --now agent-bridge-admin.socket agent-bridge-broker.socket agent-bridge-broker.service
for unit in agent-bridge-{admin.socket,broker.socket,broker.service}; do
  systemctl is-active "$unit"
done
```

Expect successful validation, all doctor checks marked OK and three active
units. The broker uses its private state directory for SQLite temporary files
under `ProtectSystem=strict`. Keep that directory writable by the runner.

## 6. Check the real broker (root)

This uses the gateway account and makes a read-only project lookup. It requires
the sample project and does not send a prompt. Expect six tools and a project
named `demo`. Stop if the client returns an error.

```bash
set -eo pipefail
runuser -u gateway -- timeout 30 /usr/local/bin/agent-bridge mcp /run/agent-bridge-broker/bridge.sock 0 <<'MCP'
{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"setup","version":"1"}}}
{"jsonrpc":"2.0","method":"notifications/initialized"}
{"jsonrpc":"2.0","id":2,"method":"tools/list"}
{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"agent_projects","arguments":{"agent":"claude","query":"demo"}}}
MCP
```

## 7. Connect a client

Run a trusted local client as gateway. For clients supporting an
`mcpServers` map, use the following configuration. The final zero is the
UID of the system socket listener. Keep the client unprivileged.

```json
{
  "mcpServers": {
    "coding-agents": {
      "command": "/usr/local/bin/agent-bridge",
      "args": ["mcp", "/run/agent-bridge-broker/bridge.sock", "0"]
    }
  }
}
```

For remote clients see [authenticated proxy setup](remote.md). Once the owner
approves a live turn, run the [README example](../README.md) with a fresh UUID.
Expect a summary of the demo README. Reconnect and retrieve it with the same
key. Resending identical input with that key should return the same request ID.

## Adapt the layout

- For home-based workspaces, create `/home/runner/git` and `/home/runner/scratch`
  with mode 0700 as runner. Set `projects_root` and `standalone_root` to those
  absolute paths and replace the two workspace paths in the service's
  `ReadWritePaths`. Create the demo under the new projects root. Keep private
  configuration, staging and credentials outside both roots.
- Each direct project directory is discoverable. Use distinct names. A new
  conversation without a project gets a separate directory under the standalone
  root. Moving directories later can break saved provider sessions.
- To switch providers, see [configuration](operations.md), [Codex](providers/codex.md)
  and [Antigravity](providers/antigravity.md). Adapt the provider block,
  executable, private jobs directory where required and the test's agent name.
  Omit unused providers. Keep both numeric UIDs.

## Troubleshooting and rollback

| Symptom | Check |
| --- | --- |
| Missing user bus | Check `loginctl user-status runner` and `/run/user/$(id -u runner)/bus`. |
| Broker fails to start | Read `journalctl -u agent-bridge-broker.service -n 40` locally. Check directory ownership, SQLite temporary storage and both socket units. |
| Permission denied | Confirm the gateway UID, socket group and directory traversal. Keep the admin socket root-only. |
| Login renewal required | Have the owner renew the session as runner. Check the existing request before resubmitting. |
| Sandbox failure | Verify systemd, AppArmor, nested user namespaces and Bubblewrap. Never grant full access to bypass a failed sandbox. |

For a failed first install, disconnect clients and check
`/usr/local/bin/agent-bridge admin requests list` as root. After draining work,
run `systemctl disable --now agent-bridge-admin.socket agent-bridge-broker.socket agent-bridge-broker.service`.
Preserve state, configuration and logs for diagnosis. For upgrades follow
[recovery guidance](operations.md).
