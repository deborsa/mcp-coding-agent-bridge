#!/usr/bin/env bash
# Run from the repository root with a complete Git history.
set -euo pipefail
tmp=$(mktemp -d)
trap 'rm -rf -- "$tmp"' EXIT

fetch() {
  local url=$1 digest=$2
  curl --proto '=https' --proto-redir '=https' -fsSL --retry 3 "$url" -o "$tmp/tool.tar.gz"
  echo "$digest  $tmp/tool.tar.gz" | sha256sum --check
}

fetch https://github.com/gitleaks/gitleaks/releases/download/v8.30.1/gitleaks_8.30.1_linux_x64.tar.gz \
  551f6fc83ea457d62a0d98237cbad105af8d557003051f41f3e7ca7b3f2470eb
tar -xzf "$tmp/tool.tar.gz" -C "$tmp" gitleaks
"$tmp/gitleaks" git --redact=100 --no-banner --log-opts=--all .

fetch https://github.com/EmbarkStudios/cargo-deny/releases/download/0.22.3/cargo-deny-0.22.3-x86_64-unknown-linux-musl.tar.gz \
  f035cdae94653ba549241b4ef9e442b35649e9f7f5c1ee462381571763a9ff8c
tar -xzf "$tmp/tool.tar.gz" -C "$tmp" --strip-components=1 cargo-deny-0.22.3-x86_64-unknown-linux-musl/cargo-deny
"$tmp/cargo-deny" --locked check advisories licenses sources
