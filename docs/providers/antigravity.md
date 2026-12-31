# Antigravity

Install the official agy CLI as runner. Complete login interactively. Confirm agy models returns a usable catalog and select the billing setting use_g1_credits explicitly. Validate systemd user services, PrivatePIDs (upstream 257), AppArmor, user namespaces and nested bubblewrap on the actual host.

The adapter uses --no-server and stream JSON. Before restricted execution the broker may refresh credentials via agy usage --json. This can change the stored login. Restricted jobs receive a stripped token and need at least eleven minutes of remaining validity. If renewal fails, have the owner sign in again using the installed CLI. An invalid catalog can also indicate changed output formatting. Full access uses --dangerously-skip-permissions and the configured runtime cap.

## Verify the CLI

Follow the [official Antigravity documentation](https://antigravity.google/docs/).
Run the following as the runner. Check the output locally and keep account
details out of diagnostics shared with others.

```bash
command -v agy
agy --version
agy login --status
agy models
```

Use the [Antigravity example](../../examples/antigravity-only.json).
Set the absolute executable path and both UIDs. As root, create the state
directory with `install -d -o runner -g runner -m 0700 /var/lib/agent-bridge/jobs/antigravity`.
Confirm the model list again through `agent_models` before a live test.
