# Remote clients

Use [sigbit/mcp-auth-proxy](https://github.com/sigbit/mcp-auth-proxy) as the reference adapter. Another authenticated stdio-to-Streamable-HTTP proxy can implement the same contract. No custom launcher is required.

Run one proxy instance as gateway. Install a verified upstream release. Use its documented OAuth/OIDC configuration, protected state and an exact owner allowlist. Reject unverified identities. Validate issuer, audience, scopes and redirect URIs. Close client registration outside controlled onboarding. Never use wildcard access.

Append these arguments after the proxy options.

```text
-- /usr/local/bin/agent-bridge mcp /run/agent-bridge-broker/bridge.sock 0
```

Terminate HTTPS at the proxy or a trusted reverse proxy. Bind any plaintext upstream to loopback. Restrict hosts and origins, replace untrusted forwarding headers and avoid buffering event streams. Preserve OAuth discovery and callback routes. Keep access tokens, request bodies and query parameters out of logs.

For ChatGPT, register the HTTPS /mcp URL in the intended account, authorize only the owner, close registration and review tool confirmations. Before relying on it, test unauthorized and second-account rejection, discovery, six tools, concurrent sessions, cancellation, timeout, token refresh, reconnect and restart. Prefer asynchronous jobs. The reference deployment has not completed this qualification yet.
