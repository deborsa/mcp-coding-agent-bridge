# MCP Coding Agent Bridge

**Your coding agents. Your server. One MCP endpoint.**

Delegate work to existing coding agents on Linux, disconnect, then retrieve the result by request ID or idempotency key. Resume a conversation with the agent that owns it. Choose any combination of Codex, Claude Code and Antigravity.

> **Preview · Linux with systemd · Single owner**
>
> Start with a disposable project and a fresh database. Live provider and remote proxy compatibility still need clean-host verification. [Review the security model](SECURITY.md) before connecting a client.

## A second opinion on a change

Keep coding in your usual CLI. From an MCP client, ask Claude Code and Antigravity to review the same commit in separate read-only threads. Save both request keys and disconnect. Later, retrieve the two reviews and send a follow-up to the thread that raised a concern. Supply the commit ID and make sure each reviewer can read it.

## Why use it?

A dropped MCP connection can leave you wondering whether a request ran. MCP Coding Agent Bridge records acceptance in SQLite before dispatch. Retry the identical request with the same key to obtain the existing receipt. Ambiguous execution stays visible for reconciliation. External effects do not have an exactly-once guarantee.

One Rust executable, `agent-bridge`, provides the stdio gateway, broker and administration CLI. The broker owns job state, thread grants and recovery. No separate database server is needed.

```text
MCP client -> [optional authenticated proxy] -> stdio gateway
                                                     |
                                                Unix socket
                                                     |
root-only administration ------------------------> broker <-> SQLite
                                                     |
                                       enabled local agent adapters
```

| Adapter | Connection | Setup |
| --- | --- | --- |
| Codex | Managed App Server over WebSocket | [Requirements](docs/providers/codex.md) |
| Claude Code | Print mode in a transient user unit | [Requirements](docs/providers/claude.md) |
| Antigravity | Stream JSON in a transient user unit | [Requirements](docs/providers/antigravity.md) |

## Quickstart with Claude Code

You need a Linux host with systemd 257 or newer for this example, a signed-in Claude Code installation, and an MCP client that can launch a local stdio server. Local use requires no domain or OAuth proxy.

```sh
git clone https://github.com/deborsa/mcp-coding-agent-bridge.git
cd mcp-coding-agent-bridge
```

Follow the [single-provider installation](docs/installation.md) with the Claude example. Run the gateway under the configured gateway account. Call `agent_projects` with `{"agent":"claude"}` and choose an existing project. Then call `agent_send` with a fresh UUID and your project name.

```json
{
  "agent": "claude",
  "thread_id": null,
  "project": "demo",
  "permissions": "read_only",
  "message": "Summarize the README. Do not edit files.",
  "async": true,
  "idempotency_key": "11111111-1111-4111-8111-111111111111"
}
```

Save the key before sending. After reconnecting, call `agent_result` with your original key.

```json
{
  "idempotency_key": "11111111-1111-4111-8111-111111111111",
  "wait_seconds": 45
}
```

While the job is running, repeat the lookup with the latest `progress_cursor`. Use the returned thread ID and a **new** key for a follow-up. Omit `project` when continuing a thread.

| Tool | Purpose |
| --- | --- |
| `agent_projects` | Find a workspace |
| `agent_threads` | Find an existing conversation |
| `agent_models` | Inspect available model choices |
| `agent_send` | Start or continue a task |
| `agent_result` | Read progress and retrieve the final answer |
| `agent_cancel` | Cancel pending work |

See the [tool and administration guide](docs/operations.md) or use the optional [agent instructions](skills/agent-communication/SKILL.md).

## When to choose it

SSH and tmux are simpler for interactive terminal access. A transport proxy can expose a single stdio server. MCP Coding Agent Bridge adds durable delegation, bounded progress, permission decisions and recovery across multiple agent installations. It requires a trusted owner and Linux service administration.

Read [security](SECURITY.md) before granting access. See [remote clients](docs/remote.md), [configuration and recovery](docs/operations.md), [contributing](CONTRIBUTING.md) and [Apache-2.0](LICENSE).
