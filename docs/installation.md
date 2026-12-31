# Install one provider

Start on a fresh machine. If an account, service or database already exists, use the [upgrade checklist](operations.md) before making changes. For an automated setup, report the detected accounts, paths and required privileges to the owner first. Leave sign-in and billing decisions to the owner.

## 1. Build as an unprivileged user

Test candidates are Debian 13 and Ubuntu 26.04 with systemd. Verify the selected adapter's requirements first. The example uses separate unprivileged accounts named runner and gateway with their own groups. Never give runner sudo or privileged group membership. If either account, unit, directory or executable exists, inspect it and back it up before proceeding. Use the upgrade procedure for an existing database.

As an administrator, install the build and runtime prerequisites for this Claude Code example.

```sh
apt-get update
apt-get install build-essential pkg-config libsqlite3-dev bubblewrap socat dbus-user-session python3
systemctl --version
```

Check for systemd 257 or newer and a running system manager. Install Rust with rustfmt and Clippy as an unprivileged builder. The candidate toolchain is 1.101.0.
Build from the reviewed source as the builder.

```sh
cargo fmt --check
cargo test --locked
cargo clippy --locked --all-targets -- -D warnings
cargo build --release --locked
python3 scripts/test-mcp.py target/release/agent-bridge
python3 scripts/test-config.py target/release/agent-bridge
python3 scripts/check-project.py
```

The smoke test uses a simulated broker. A passing build alone cannot verify a provider login.

## 2. Install on a fresh host

Check for an existing command first. Other projects also ship an executable named `agent-bridge`. If found, stop and choose a dedicated installation directory. Use its absolute path in the service, proxy, client and administrative commands. On a fresh host only, create missing accounts and directories as an administrator. Substitute actual account names in all units and paths if they differ.

```sh
id runner || useradd --create-home --user-group runner
id gateway || useradd --system --user-group --create-home gateway
id -u runner
id -u gateway
loginctl enable-linger runner
install -d -o root -g runner -m 0750 /etc/agent-bridge
install -d -o runner -g runner -m 0700 /var/lib/agent-bridge /var/lib/agent-bridge/jobs /var/lib/agent-bridge/jobs/claude
install -d -o runner -g runner -m 0700 /srv/workspaces/projects /srv/workspaces/standalone /srv/workspaces/projects/demo
(
  set -eu
  dest=/usr/local/bin/agent-bridge
  if command -v agent-bridge >/dev/null 2>&1 || [ -e "$dest" ] || [ -L "$dest" ]; then
    echo "Existing agent-bridge detected. Review the installation path." >&2
    exit 1
  fi
  install -o root -g root -m 0755 target/release/agent-bridge "$dest"
) || exit 1
test -e /etc/agent-bridge/broker.json || install -o root -g runner -m 0640 examples/claude-only.json /etc/agent-bridge/broker.json
```

## 3. Configure the runner

Have the owner install and sign in to [Claude Code](providers/claude.md) as runner. Never handle their login codes. Add a sample README under demo. Set both numeric UIDs and the absolute CLI path in the JSON file. Match the unit's writable paths to the configured roots. Ensure gateway can traverse the socket directory. Use the other examples for additional providers and create each jobs directory with mode 0700.
## 4. Start the broker

Check configuration and service prerequisites. Resolve every error before enabling units.

```sh
runuser -u runner -- agent-bridge config validate /etc/agent-bridge/broker.json
runuser -u runner -- agent-bridge doctor /etc/agent-bridge/broker.json
systemd-analyze verify deployment/agent-bridge-*
install -m 0644 deployment/agent-bridge-* /etc/systemd/system/
systemctl daemon-reload
systemctl enable --now agent-bridge-admin.socket agent-bridge-broker.socket agent-bridge-broker.service
systemctl status agent-bridge-broker.socket agent-bridge-admin.socket
```

Both sockets and the broker should be active. Check with `systemctl is-active agent-bridge-{admin.socket,broker.socket,broker.service}` in Bash.

## 5. Connect a client

Configure a trusted local stdio client running as gateway with executable `/usr/local/bin/agent-bridge` and arguments `["mcp","/run/agent-bridge-broker/bridge.sock","0"]`. The zero identifies the system listener. For other users use the [authenticated proxy](remote.md). Never relax the socket permissions.
For clients using an `mcpServers` map, use this entry under the gateway account.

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

Confirm six tools, complete the [README example](../README.md), reconnect and verify the same result. Resend the identical request with the same key and check that its request ID is unchanged. Record the OS, systemd and CLI versions. Stop if the owner must approve a login or if a sandbox is unavailable.

## If setup fails

- **Missing user bus** — verify the runner UID, lingering and the runner's user manager. Check that the bus socket exists under `/run/user/UID/`.
- **Gateway permission denied** — check the client's effective UID, gateway group and socket directory traversal. Keep the listener UID at zero for the supplied system sockets.
- **Login renewal required** — ask the owner to refresh the selected CLI session as runner. Recheck the request status before retrying.
- **Failed first install** — disconnect clients, inspect active work, then stop and disable both sockets and the broker. Keep the database, job files and configuration for investigation. Restore backed-up units only after checking that no new work would be lost.
