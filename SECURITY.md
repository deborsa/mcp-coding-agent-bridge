# Security

This release candidate assumes one trusted owner. Every authorized gateway process represents that owner. The broker receives no cloud identity. Use separate accounts and a root-controlled configuration. Protect SQLite, WAL files, job directories, backups and logs as sensitive data. Provider requests can send project content to external services.

Read-only execution limits changes. Files readable by the runner may still be exposed. A workspace root controls selection and does not guarantee confidentiality. Verify sandbox, network and socket restrictions separately for each provider. Never use untrusted workspaces with elevated permissions.

Keep automatic grants and provisional text disabled. Full access may expose all runner privileges and credentials. Review the exact request locally. Approval persists on the thread until revoked. Revocation cannot undo previous actions.

Report vulnerabilities privately through GitHub security advisories when available. Do not post tokens, raw logs, prompts or personal data in public issues or pull requests.
