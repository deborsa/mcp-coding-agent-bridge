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

## Continuous integration

Check runs on pushes to main, pull requests and manual dispatch. Superseded
runs on the same ref are cancelled. Use Bash on Linux x86-64 with curl,
tar, Git and Rust to run `bash scripts/check-security.sh` from a full clone.
The script checks pinned tool archives before extraction. It scans reachable
Git history with redacted Gitleaks output and checks the locked dependency
graph with cargo-deny against RustSec, license and source policies. Review
tool versions and archive digests together when upgrading. Never paste an
unredacted finding into a pull request.

Dependabot groups Cargo patches weekly. Review Rust 0.x minor updates
individually for compatibility. Security updates remain separate.

## Release preparation

After approval, dispatch Prepare release on an existing reviewed version tag
with `gh workflow run release.yml --ref vX.Y.Z`. Only a matching package
version can create an unpublished draft. Before publishing, verify the tag,
archive contents, checksums, platform support, third-party notices and
redistribution rights. Repackage with any required notices and regenerate
checksums before approval. No workflow deploys to a server.
