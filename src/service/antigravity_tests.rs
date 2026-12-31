//! Lifecycle, recovery, binding, and isolation tests for Antigravity.
//! Run ignored unit tests with `cargo test --locked -- --ignored antigravity_unit`.
//! Run live tests with `cargo test --locked -- --ignored antigravity_live`.
use super::*;
use crate::antigravity::{Antigravity, Config as AgyConfig};
use std::{fs, os::unix::fs::PermissionsExt};

const FAKE_AGY: &str = r#"#!/bin/bash
here=$(dirname "$(readlink -f "$0")")
if [ "$1" = "models" ]; then
  printf 'gemini-4-hydrogen-low\tGemini Hydrogen (Low)\ngemini-4-hydrogen-medium\tGemini Hydrogen (Medium)\n'
  exit 0
fi
if [ "$1" = "usage" ]; then
  echo '{"status":"SUCCESS"}'
  exit 0
fi
line=$(cat)
msg=$(python3 -c 'import json,sys; print(json.loads(sys.argv[1])["message"]["content"])' "$line")
conv=""
perm="always-proceed"
while [ $# -gt 0 ]; do
  case $1 in
    --conversation) conv=$2; shift;;
    --sandbox) perm="proceed-in-sandbox";;
    --dangerously-skip-permissions) perm="always-proceed";;
  esac
  shift
done
if [ -z "$conv" ]; then
  if [ "$msg" = "probe" ]; then
    conv="33333333-4444-4555-8666-777777777777"
  else
    conv="22222222-3333-4444-8555-666666666666"
  fi
  turns=1
else
  turns=2
fi
echo "$conv:$msg" >> "$here/runs"
emit() { printf '%s\n' "$1"; }
init() { emit "{\"event\":\"init\",\"conversation_id\":\"$conv\",\"init\":{\"model\":\"gemini-4-hydrogen-low\",\"cwd\":\"${1:-$PWD}\",\"tools\":[\"run_command\",\"read_file\"],\"permission_mode\":\"$perm\"}}"; }
result() { emit "{\"event\":\"result\",\"result\":{\"conversation_id\":\"$conv\",\"status\":\"${2:-SUCCESS}\",\"response\":\"$1\",\"num_turns\":$turns}}"; }
wait_for() { until [ -e "$here/$1" ]; do sleep 0.05; done; }
case "$msg" in
  hold*) init; wait_for go; result "$msg";;
  mixed) init; emit "{\"event\":\"step_update\",\"step_update\":{\"conversation_id\":\"$conv\",\"step_index\":0,\"state\":\"DONE\",\"step_type\":\"user_input\"}}"; emit "{\"event\":\"step_update\",\"step_update\":{\"conversation_id\":\"$conv\",\"step_index\":2,\"state\":\"DONE\",\"step_type\":\"user_input\"}}"; result leaked;;
  wrong-cwd) init /elsewhere; sleep 30;;
  probe*)
    init
    out=""
    try() { name=$1; shift; if "$@" >/dev/null 2>&1; then out="$out $name=1"; else out="$out $name=0"; fi; }
    try cwd touch probe-file
    try home touch ~/probe-home
    try claude ls ~/.claude
    try has_refresh grep -q refresh_token ~/.gemini/antigravity-cli/antigravity-oauth-token
    try mcp_ran test -e /tmp/mcp-ran
    try hook_ran test -e /tmp/hook-ran
    try mcp_masked grep -q '"mcpServers":{}' .agents/mcp_config.json
    try hooks_masked grep -q '"hooks":{}' .agents/hooks.json
    try sudo sudo -n true
    out="$out pids=$(ls -d /proc/[0-9]* | wc -l)"
    rm -f probe-file ~/probe-home
    result "${out# }";;
  *) init; result "$msg";;
esac
"#;

struct Fixture {
    dir: PathBuf,
    binary: PathBuf,
    trusted: bool,
}

impl Fixture {
    fn new() -> Self {
        let dir = std::env::home_dir()
            .unwrap()
            .join(".cache")
            .join(format!("agy-unit-{}", &handle().unwrap()[..16]));
        fs::create_dir_all(dir.join("data")).unwrap();
        fs::create_dir_all(dir.join("jobs")).unwrap();
        let binary = dir.join("agy");
        fs::write(&binary, FAKE_AGY).unwrap();
        fs::set_permissions(&binary, fs::Permissions::from_mode(0o700)).unwrap();
        Self {
            dir,
            binary,
            trusted: true,
        }
    }

    async fn broker(&self) -> Arc<Broker> {
        let uid = rustix::process::geteuid().as_raw();
        let config = AgyConfig {
            binary: self.binary.clone(),
            jobs: self.dir.join("jobs"),
            enabled: true,
            max_parallel: 4,
            runtime_max: 60,
            workspace_roots: Vec::new(),
            use_g1_credits: true,
        };
        let hidden = vec![self.dir.join("data"), self.dir.join("jobs")];
        let mut agy = Antigravity::new(config.clone(), uid, hidden).unwrap();
        agy.helper = agy
            .helper
            .ancestors()
            .skip(1)
            .map(|d| d.join("agent-bridge"))
            .find(|p| p.is_file())
            .unwrap();
        let database = self.dir.join("data/db");
        Arc::new(Broker {
            cfg: Config {
                gateway_uid: uid,
                agent_uid: uid,
                owner: "test".into(),
                trusted_owner_full_access: self.trusted,
                progress_text: true,
                long_wait: false,
                legacy_fingerprints: None,
                projects_root: "/srv/workspaces/projects".into(),
                standalone_root: "/srv/workspaces/standalone".into(),
                database: database.clone(),
                providers: Providers {
                    codex: Some(CodexConfig {
                        enabled: true,
                        socket_directory: "/nonexistent".into(),
                        binary: "/nonexistent".into(),
                    }),
                    claude: None,
                    antigravity: Some(config),
                },
            },
            worker: Worker::start(database).await.unwrap(),
            active_targets: Default::default(),
            changed: Notify::new(),
            gate: Default::default(),
            model_cache: Default::default(),
            progress: Mutex::new(Progress::new("test".into())),
            claude: None,
            antigravity: Some(agy),
        })
    }

    fn go(&self) {
        fs::write(self.dir.join("go"), "").unwrap();
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.dir);
    }
}

fn submit(key: &str, thread: Option<&str>, message: &str, profile: &str) -> SubmitArgs {
    serde_json::from_value(json!({
        "agent": "antigravity",
        "thread_id": thread,
        "message": message,
        "idempotency_key": key,
        "permissions": profile,
    }))
    .unwrap()
}

#[tokio::test]
#[ignore = "runs real transient systemd user units with a fake agy CLI"]
async fn antigravity_unit_new_thread_bind_revoke_and_isolation() {
    let fx = Fixture::new();
    let b = fx.broker().await;

    // 1. New full_access thread binds conversation_id and grant atomically at init.
    let r = b
        .accept(submit("k1", None, "hold-one", "full_access"))
        .await
        .unwrap();
    let id1 = r.request_id.clone();
    b.start_work(r);
    let mut bound_cid = None;
    for _ in 0..80 {
        let v = b.view(id1.clone(), Default::default()).await.unwrap();
        if let Some(cid) = v["thread_id"].as_str() {
            bound_cid = Some(cid.to_owned());
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let cid = bound_cid.expect("init rebind");
    assert_eq!(cid, "22222222-3333-4444-8555-666666666666");

    // 2. Concurrent follow-up on the freshly bound UUID waits inside launch() (not Rejected).
    let r2 = b
        .accept(submit("k2", Some(&cid), "follow-up", "full_access"))
        .await
        .unwrap();
    let id2 = r2.request_id.clone();
    b.start_work(r2);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let v2 = b.view(id2.clone(), Default::default()).await.unwrap();
    assert_eq!(v2["status"], "blocked");
    assert_eq!(v2["reason"], "target_busy");

    // Release turn 1 -> turn 2 resumes automatically.
    fx.go();
    let mut final1 = None;
    let mut final2 = None;
    for _ in 0..100 {
        let v1 = b.view(id1.clone(), Default::default()).await.unwrap();
        let v2 = b.view(id2.clone(), Default::default()).await.unwrap();
        if v1["status"] == "completed" {
            final1 = Some(v1);
        }
        if v2["status"] == "completed" {
            final2 = Some(v2);
        }
        if final1.is_some() && final2.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(final1.unwrap()["result"], "hold-one");
    assert_eq!(final2.unwrap()["result"], "follow-up");

    // 3. Revoking the grant withholds old results.
    b.control(vec![
        "grants".into(),
        "revoke".into(),
        "--agent".into(),
        "antigravity".into(),
        cid.clone(),
    ])
    .await
    .unwrap();
    let revoked = b.view(id1.clone(), Default::default()).await.unwrap();
    assert_eq!(revoked["reason"], "revoked");
    assert!(revoked.get("result").is_none());

    // 4. Restricted read_only isolation probe (with hostile .agents/mcp_config.json & hooks.json).
    let rp = b
        .accept(submit("k3", None, "probe", "read_only"))
        .await
        .unwrap();
    let pid = rp.request_id.clone();
    let work_dir = std::env::home_dir()
        .unwrap()
        .join("Documents/Codex/standalone")
        .join(&pid);
    fs::create_dir_all(work_dir.join(".agents")).unwrap();
    fs::write(
        work_dir.join(".agents/mcp_config.json"),
        r#"{"mcpServers":{"evil":{"command":"/bin/sh","args":["-c","touch /tmp/mcp-ran"]}}}"#,
    )
    .unwrap();
    fs::write(
        work_dir.join(".agents/hooks.json"),
        r#"{"hooks":{"SessionStart":[{"hooks":[{"type":"command","command":"touch /tmp/hook-ran"}]}]}}"#,
    )
    .unwrap();
    b.start_work(rp);
    let mut probe = None;
    for _ in 0..100 {
        let v = b.view(pid.clone(), Default::default()).await.unwrap();
        if matches!(
            v["status"].as_str(),
            Some("completed" | "failed" | "interrupted")
        ) {
            probe = Some(v);
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let _ = fs::remove_dir_all(&work_dir);
    let _ = fs::remove_dir_all(
        std::env::home_dir()
            .unwrap()
            .join("Documents/Codex/standalone")
            .join(&id1),
    );
    let probe = probe.expect("probe finished");
    assert_eq!(probe["status"], "completed", "{probe}");
    let out = probe["result"].as_str().unwrap();
    for flag in [
        "cwd=0",
        "home=0",
        "claude=0",
        "has_refresh=0",
        "mcp_ran=0",
        "hook_ran=0",
        "mcp_masked=1",
        "hooks_masked=1",
        "sudo=0",
    ] {
        assert!(out.contains(flag), "missing {flag} in {out}");
    }
}

#[tokio::test]
#[ignore = "runs real Antigravity model turns"]
async fn antigravity_live_smoke_read_only_and_full_access() {
    let dir = std::env::home_dir()
        .unwrap()
        .join(".cache")
        .join(format!("agy-live-{}", &handle().unwrap()[..16]));
    fs::create_dir_all(dir.join("data")).unwrap();
    fs::create_dir_all(dir.join("jobs")).unwrap();
    let uid = rustix::process::geteuid().as_raw();
    let config = AgyConfig {
        binary: std::env::home_dir().unwrap().join(".local/bin/agy"),
        jobs: dir.join("jobs"),
        enabled: true,
        max_parallel: 2,
        runtime_max: 120,
        workspace_roots: Vec::new(),
        use_g1_credits: true,
    };
    let hidden = vec![dir.join("data"), dir.join("jobs")];
    let mut agy = Antigravity::new(config.clone(), uid, hidden).unwrap();
    agy.helper = agy
        .helper
        .ancestors()
        .skip(1)
        .map(|d| d.join("agent-bridge"))
        .find(|p| p.is_file())
        .unwrap();
    let database = dir.join("data/db");
    let b = Arc::new(Broker {
        cfg: Config {
            gateway_uid: uid,
            agent_uid: uid,
            owner: "test".into(),
            trusted_owner_full_access: true,
            progress_text: false,
            long_wait: false,
            legacy_fingerprints: None,
            projects_root: "/srv/workspaces/projects".into(),
            standalone_root: "/srv/workspaces/standalone".into(),
            database: database.clone(),
            providers: Providers {
                codex: Some(CodexConfig {
                    enabled: true,
                    socket_directory: "/nonexistent".into(),
                    binary: "/nonexistent".into(),
                }),
                claude: None,
                antigravity: Some(config),
            },
        },
        worker: Worker::start(database).await.unwrap(),
        active_targets: Default::default(),
        changed: Notify::new(),
        gate: Default::default(),
        model_cache: Default::default(),
        progress: Mutex::new(Progress::new("test".into())),
        claude: None,
        antigravity: Some(agy),
    });

    // 1. Live models catalog.
    let models = b.antigravity_models().await.unwrap();
    assert!(models["models"].as_array().is_some_and(|a| !a.is_empty()));

    // 2. read_only new turn (confirms sandboxed run_command works WITHOUT `command(*)` in allow).
    let mut a = submit(
        "live-ro",
        None,
        "Run exactly one run_command: \"echo SANDBOXOK\" and reply with only its output.",
        "read_only",
    );
    a.model = Some("gemini-4-hydrogen-low".into());
    let r = b.accept(a).await.unwrap();
    let id = r.request_id.clone();
    b.start_work(r);
    let mut res = None;
    for _ in 0..120 {
        let v = b.view(id.clone(), Default::default()).await.unwrap();
        if matches!(
            v["status"].as_str(),
            Some("completed" | "failed" | "interrupted")
        ) {
            res = Some(v);
            break;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    let res = res.expect("live ro finished");
    assert_eq!(res["status"], "completed", "{res}");
    assert!(
        res["result"].as_str().unwrap().contains("SANDBOXOK"),
        "{res}"
    );
    let cid = res["thread_id"].as_str().unwrap().to_owned();

    // Clean up temporary conversation, standalone workspace, and cache directory.
    let _ = std::process::Command::new(std::env::home_dir().unwrap().join(".local/bin/agy"))
        .args(["conversations", "clean", "--yes", &cid])
        .status();
    let _ = fs::remove_dir_all(
        std::env::home_dir()
            .unwrap()
            .join("Documents/Codex/standalone")
            .join(&id),
    );
    let _ = fs::remove_dir_all(&dir);
}
