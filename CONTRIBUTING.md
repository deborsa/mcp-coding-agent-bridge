# Contributing

Issues and pull requests are welcome. Use English and synthetic examples.
For suspected vulnerabilities, follow [SECURITY.md](SECURITY.md).

## Reproduce the problem

Include the bridge revision, Linux distribution, systemd version, provider CLI
version and a minimal sequence of steps. Describe the expected and observed
behavior. Remove hostnames, user names, private paths, prompts, credentials,
request identifiers and conversation data.

## Submit a change

1. Build on Linux with Rust, pkg-config, SQLite development headers and Python 3.
2. Keep patches focused. Add a regression test and update the applicable guide.
3. Run the [build and smoke checks](docs/installation.md) and
   `python3 scripts/check-project.py`. Use a disposable machine for systemd
   tests. Keep live credentials and provider calls out of public CI.
4. Explain the effect on stored requests, permission checks and recovery.
   Include upgrade instructions for any change to persisted data.

Only submit work you have permission to contribute under [Apache-2.0](LICENSE).
Identify third-party material, its origin and the terms that apply.
