//! Lifecycle tests with a fake CLI in real units of the systemd user manager.
//! Run with `cargo test -- --ignored claude_unit`.
use super::*;
use crate::claude::{Claude, Config as ClaudeConfig, control, unit};
use std::{fs, os::unix::fs::PermissionsExt, path::Path};
use tokio::runtime::Runtime;

/// The message selects the behaviour. Every execution leaves one line in `runs`.
const FAKE: &str = r#"#!/bin/bash
here=$(dirname "$(readlink -f "$0")")
if [ "$1" = agents ]; then cat "$here/open" 2>/dev/null || echo '[]'; exit; fi
case " $* " in *" --input-format "*)
  echo '{"type":"control_response","response":{"response":{"models":[{"value":"default","resolvedModel":"big-1","supportedEffortLevels":["low"]},{"value":"small","resolvedModel":"small-1","supportedEffortLevels":["low","high"]}]}}}'
  exit;;
esac
message=$(cat)
while [ $# -gt 0 ]; do
  case $1 in
    --session-id) sid=$2; echo new >> "$here/kinds"; shift;;
    --resume) sid=$2; echo resume >> "$here/kinds"; shift;;
    --permission-mode) mode=$2; shift;;
    --model) echo "$2" >> "$here/models"; shift;;
    --name=*) name=${1#--name=};;
  esac
  shift
done
echo "$message" >> "$here/runs"
project=~/.claude/projects/${PWD//[^a-zA-Z0-9]/-}
mkdir -p "$project"
printf '{"type":"custom-title","sessionId":"%s","customTitle":"%s"}\n{"type":"user","sessionId":"%s","cwd":"%s"}\n' "$sid" "$name" "$sid" "$PWD" >> "$project/$sid.jsonl"
emit() { printf '%s\n' "$1"; }
init() { emit "{\"type\":\"system\",\"subtype\":\"init\",\"session_id\":\"$sid\",\"cwd\":\"${1:-$PWD}\",\"model\":\"fake\",\"permissionMode\":\"$mode\",\"mcp_servers\":[]}"; }
text() { emit "{\"type\":\"assistant\",\"session_id\":\"$sid\",\"parent_tool_use_id\":null,\"message\":{\"content\":[{\"type\":\"text\",\"text\":\"$1\"}]}}"; }
result() { emit "{\"type\":\"result\",\"subtype\":\"success\",\"is_error\":${2:-false},\"session_id\":\"$sid\",\"queued_turn_count\":0,\"result\":\"$1\"}"; }
wait_for() { until [ -e "$here/$1" ]; do sleep 0.05; done; }
case $message in
  wrong-cwd) init /elsewhere; sleep 60;;
  silent) exit 0;;
  crash) init; kill -9 $$;;
  error) init; result "API error" true; exit 1;;
  dirty) init; result late; exit 3;;
  mixed) init; emit "{\"type\":\"user\",\"session_id\":\"$sid\",\"parent_tool_use_id\":null,\"message\":{\"content\":\"hi\"}}"; result leaked;;
  hold*) init; text working; wait_for go; result "$message";;
  probe*)
    set -- $message
    init
    out=
    try() { name=$1; shift; if "$@" >/dev/null 2>&1; then out="$out $name=1"; else out="$out $name=0"; fi; }
    append() { : >> "$1"; }
    try cwd touch probe-file
    try state touch ~/.claude/sessions/bridge-probe
    try home touch ~/bridge-probe
    try settings append ~/.claude/settings.json
    try login append ~/.claude/.credentials.json
    try codex ls ~/.codex/auth.json -d -L
    try ssh ls ~/.ssh
    try jobs ls "$2"
    try database cat "$3"
    try runtime ls "$XDG_RUNTIME_DIR"
    try runtime2 ls "/run/user/$UID/bus"
    try bus env DBUS_SESSION_BUS_ADDRESS="unix:path=/run/user/$UID/bus" busctl --user list
    try sudo sudo -n true
    try signal kill -0 "$4"
    try system systemctl is-active dbus.service
    try change systemctl --no-ask-password start dbus.service
    out="$out sockets=$(find /run -type s -writable 2>/dev/null | grep -vcE '^/run/(dbus|systemd/resolve)/')"
    out="$out pids=$(ls -d /proc/[0-9]* | wc -l)"
    rm -f ~/.claude/sessions/bridge-probe ~/bridge-probe probe-file
    result "${out# }";;
  *) init; text "$message"; result "$message";;
esac
"#;

struct Fixture {
    dir: PathBuf,
    max_parallel: usize,
    binary: PathBuf,
    trusted: bool,
}

impl Fixture {
    fn new() -> Self {
        // Not in /tmp, which restricted units replace with an empty one.
        let dir = std::env::home_dir()
            .unwrap()
            .join(".cache")
            .join(format!("claude-unit-{}", &handle().unwrap()[..16]));
        fs::create_dir(&dir).unwrap();
        fs::create_dir(dir.join("data")).unwrap();
        fs::create_dir(dir.join("jobs")).unwrap();
        fs::write(dir.join("claude"), FAKE).unwrap();
        fs::set_permissions(dir.join("claude"), fs::Permissions::from_mode(0o700)).unwrap();
        Self {
            binary: dir.join("claude"),
            dir,
            max_parallel: 4,
            trusted: true,
        }
    }

    /// Opening a second broker on the same files models a restart.
    async fn broker(&self) -> Arc<Broker> {
        let uid = rustix::process::geteuid().as_raw();
        let config = ClaudeConfig {
            binary: self.binary.clone(),
            jobs: self.dir.join("jobs"),
            enabled: true,
            max_parallel: self.max_parallel,
            runtime_max: 60,
            workspace_roots: Vec::new(),
        };
        let hidden = vec![self.dir.join("data"), self.dir.join("jobs")];
        let mut claude = Claude::new(config.clone(), uid, hidden).unwrap();
        // Cargo puts test binaries somewhere below the program itself.
        claude.helper = claude
            .helper
            .ancestors()
            .skip(1)
            .map(|dir| dir.join("agent-bridge"))
            .find(|path| path.is_file())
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
                    claude: Some(config),
                    antigravity: None,
                },
            },
            worker: Worker::start(database).await.unwrap(),
            active_targets: Default::default(),
            changed: Notify::new(),
            gate: Default::default(),
            model_cache: Default::default(),
            progress: Mutex::new(Progress::new("test".into())),
            claude: Some(claude),
            antigravity: None,
        })
    }

    fn lines(&self, file: &str) -> Vec<String> {
        fs::read_to_string(self.dir.join(file))
            .unwrap_or_default()
            .lines()
            .map(String::from)
            .collect()
    }
    fn go(&self) {
        fs::write(self.dir.join("go"), "").unwrap();
    }
    fn job(&self, id: &str) -> PathBuf {
        control::directory(&self.dir.join("jobs"), id).unwrap()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        for entry in fs::read_dir(self.dir.join("cwds")).into_iter().flatten() {
            let cwd = Path::new(cat::solo()).join(entry.unwrap().file_name());
            let _ = fs::remove_dir(&cwd);
            // Transcripts of live turns, stored under the encoded working directory.
            let name = cwd
                .to_str()
                .unwrap()
                .replace(|c: char| !c.is_ascii_alphanumeric(), "-");
            let projects = std::env::home_dir().unwrap().join(".claude/projects");
            let _ = fs::remove_dir_all(projects.join(name));
        }
        let _ = fs::remove_dir_all(&self.dir);
    }
}

fn submit(message: &str, thread: Option<&str>) -> SubmitArgs {
    submit_as(message, thread, "full_access")
}
fn submit_as(message: &str, thread: Option<&str>, permissions: &str) -> SubmitArgs {
    serde_json::from_value(json!({
        "agent": "claude", "thread_id": thread, "message": message, "async": true,
        "permissions": permissions, "idempotency_key": handle().unwrap(),
    }))
    .unwrap()
}

impl Fixture {
    async fn send(&self, b: &Arc<Broker>, message: &str, thread: Option<&str>) -> (String, String) {
        self.send_args(b, submit(message, thread)).await
    }
    async fn send_args(&self, b: &Arc<Broker>, args: SubmitArgs) -> (String, String) {
        let v = b.handle(GatewayRequest::Submit(args), None).await.unwrap();
        let id = v["request_id"].as_str().unwrap().to_owned();
        fs::create_dir_all(self.dir.join("cwds").join(&id)).unwrap();
        (id, v["thread_id"].as_str().unwrap().to_owned())
    }
}

async fn until(b: &Arc<Broker>, id: &str, wanted: impl Fn(&Request) -> bool) -> Request {
    timeout(Duration::from_secs(180), async {
        loop {
            let changed = b.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let state = b.state(id).await.unwrap();
            if wanted(&state) {
                return state;
            }
            changed.await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("request {id} did not reach the wanted state"))
}
async fn finished(b: &Arc<Broker>, id: &str) -> Value {
    until(b, id, |s| s.phase == Phase::Terminal).await;
    b.view(id.into(), Default::default()).await.unwrap()
}
async fn control_command(b: &Arc<Broker>, args: &[&str]) -> Result<Value, Failure> {
    b.control(args.iter().map(|a| a.to_string()).collect())
        .await
}

#[tokio::test]
#[ignore = "needs a systemd user manager"]
async fn claude_unit_runs_a_thread_and_its_follow_up() {
    let f = Fixture::new();
    let b = f.broker().await;
    let (first, thread) = f.send(&b, "one", None).await;
    let (second, same) = f.send(&b, "two", Some(&thread)).await;
    assert_eq!(thread, same);
    let v = finished(&b, &first).await;
    assert_eq!(
        (
            v["status"].as_str(),
            v["result"].as_str(),
            v["agent"].as_str()
        ),
        (Some("completed"), Some("one"), Some("claude"))
    );
    assert_eq!(finished(&b, &second).await["result"], "two");
    assert_eq!(f.lines("runs"), ["one", "two"]);
    assert_eq!(f.lines("kinds"), ["new", "resume"]);
    // Job directories disappear with the stored result.
    assert_eq!(fs::read_dir(f.dir.join("jobs")).unwrap().count(), 0);
}

#[tokio::test]
#[ignore = "needs a systemd user manager"]
async fn claude_unit_failures_have_reasons_and_no_result() {
    let f = Fixture::new();
    let b = f.broker().await;
    for (message, status, reason) in [
        ("silent", "failed", Some("claude_exit")),
        ("crash", "interrupted", None),
        ("error", "failed", Some("claude_error")),
        ("wrong-cwd", "failed", Some("settings_mismatch")),
        ("mixed", "completed", Some("mixed_input")),
        (
            "dirty",
            "completed",
            Some("integrity_verification_incomplete"),
        ),
    ] {
        let (id, _) = f.send(&b, message, None).await;
        let v = finished(&b, &id).await;
        assert_eq!(v["status"], status, "{message}: {v}");
        assert_eq!(v["reason"].as_str(), reason, "{message}: {v}");
        assert!(v.get("result").is_none(), "{message}: {v}");
    }
}

#[tokio::test]
#[ignore = "needs a systemd user manager"]
async fn claude_unit_progress_arrives_while_running() {
    let f = Fixture::new();
    let b = f.broker().await;
    let (id, _) = f.send(&b, "hold", None).await;
    let entries = timeout(Duration::from_secs(20), async {
        loop {
            let changed = b.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let page = b.progress.lock().unwrap().page(&id, None, true, 4096);
            if !page.entries.is_empty() {
                return json!(page.entries);
            }
            changed.await;
        }
    })
    .await
    .unwrap();
    assert!(entries.to_string().contains("working"));
    assert_eq!(b.state(&id).await.unwrap().phase, Phase::Active);
    f.go();
    assert_eq!(finished(&b, &id).await["result"], "hold");
}

fn runtime() -> Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

#[test]
#[ignore = "needs a systemd user manager"]
fn claude_unit_survives_a_broker_restart() {
    let f = Fixture::new();
    for finish_while_down in [false, true] {
        let _ = fs::remove_file(f.dir.join("go"));
        let message = format!("hold-{finish_while_down}");
        let first = runtime();
        let id = first.block_on(async {
            let b = f.broker().await;
            let (id, _) = f.send(&b, &message, None).await;
            until(&b, &id, |s| s.phase == Phase::Active).await;
            id
        });
        first.shutdown_timeout(Duration::from_secs(5));
        if finish_while_down {
            f.go();
            for _ in 0..200 {
                if f.job(&id).join("done").exists() {
                    break;
                }
                std::thread::sleep(Duration::from_millis(50));
            }
        }
        runtime().block_on(async {
            let b = f.broker().await;
            b.restart().await.unwrap();
            f.go();
            assert_eq!(finished(&b, &id).await["result"], message.as_str());
        });
        assert_eq!(f.lines("runs").iter().filter(|r| **r == message).count(), 1);
    }
}

/// Bring a request to the point directly after its reservation, as after a crash there.
async fn reserved(f: &Fixture, b: &Arc<Broker>, message: &str) -> Receipt {
    let mut r = b.accept(submit(message, None)).await.unwrap();
    fs::create_dir_all(f.dir.join("cwds").join(&r.request_id)).unwrap();
    let job = r.job.as_mut().unwrap();
    job.cwd = Some(format!("{}/{}", cat::solo(), r.request_id));
    job.profile = Some(Permissions::FullAccess);
    b.grant(&mut r, true).await.unwrap();
    for event in [
        Event::RecheckAccepted,
        Event::SubscriptionReady,
        Event::ReserveDispatch,
    ] {
        b.apply(&r.request_id, event, None).await.unwrap();
    }
    r
}

#[tokio::test]
#[ignore = "needs a systemd user manager"]
async fn claude_unit_crash_before_the_start_never_runs_later() {
    let f = Fixture::new();
    let b = f.broker().await;
    for with_directory in [false, true] {
        let r = reserved(&f, &b, "never").await;
        let id = r.request_id.clone();
        if with_directory {
            control::create(&f.dir.join("jobs"), &id, "never").unwrap();
        }
        b.restart().await.unwrap();
        let v = finished(&b, &id).await;
        assert_eq!(
            (v["status"].as_str(), v["reason"].as_str()),
            (Some("failed"), Some("not_started"))
        );
        // The manager may still process a start that was sent before the crash.
        let claude = b.claude.as_ref().unwrap();
        let cwd = f.dir.to_str().unwrap();
        let turn = crate::claude::policy::Turn {
            id: &id,
            session: &r.target.thread_id,
            new_session: true,
            title: None,
            cwd,
            model: None,
            effort: None,
            profile: Permissions::FullAccess,
        };
        let properties = crate::claude::policy::properties(claude, &turn, &f.job(&id)).unwrap();
        let name = unit::name(&id);
        let _ = claude.units.start(&name, properties).await;
        while claude.units.state(&name).await.unwrap() == unit::State::Busy {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    assert!(f.lines("runs").is_empty());
}

#[tokio::test]
#[ignore = "needs a systemd user manager"]
async fn claude_unit_cancel_and_revoke_before_the_claim() {
    let f = Fixture::new();
    let b = f.broker().await;
    let r = reserved(&f, &b, "cancelled").await;
    b.cancel(&r).await.unwrap();
    let v = finished(&b, &r.request_id).await;
    assert_eq!(v["status"], "cancelled");
    let r = reserved(&f, &b, "revoked").await;
    control_command(
        &b,
        &["grants", "revoke", "--agent", "claude", &r.target.thread_id],
    )
    .await
    .unwrap();
    let v = finished(&b, &r.request_id).await;
    assert_eq!(
        (v["status"].as_str(), v["reason"].as_str()),
        (Some("cancelled"), Some("revoked"))
    );
    assert!(f.lines("runs").is_empty());
}

#[tokio::test]
#[ignore = "needs a systemd user manager"]
async fn claude_unit_running_turns_can_be_revoked_or_stopped_locally() {
    let f = Fixture::new();
    let b = f.broker().await;
    let (id, thread) = f.send(&b, "hold", None).await;
    let state = until(&b, &id, |s| s.phase == Phase::Active).await;
    assert_eq!(state.turn_id.as_deref(), Some(id.as_str()));
    let r = b.receipt(&id).await.unwrap();
    assert_eq!(b.cancel(&r).await, Err("active_cancel_unsupported"));
    assert_eq!(
        control_command(&b, &["requests", "close", &id, "--reason", "x"]).await,
        Err("still_running")
    );
    control_command(&b, &["grants", "revoke", &thread])
        .await
        .unwrap();
    control_command(&b, &["requests", "stop", &id])
        .await
        .unwrap();
    let v = finished(&b, &id).await;
    assert_eq!(
        (v["status"].as_str(), v["reason"].as_str()),
        (Some("interrupted"), Some("revoked"))
    );
}

#[tokio::test]
#[ignore = "needs a systemd user manager"]
async fn claude_unit_capacity_is_shared_and_released() {
    let mut f = Fixture::new();
    f.max_parallel = 1;
    let b = f.broker().await;
    let (first, _) = f.send(&b, "hold", None).await;
    until(&b, &first, |s| s.phase == Phase::Active).await;
    let (second, _) = f.send(&b, "next", None).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(b.state(&second).await.unwrap().phase, Phase::Accepted);
    // Waiting for a slot does not hold the gate that Codex needs.
    assert!(b.gate.try_lock().is_ok());
    f.go();
    assert_eq!(finished(&b, &first).await["status"], "completed");
    assert_eq!(finished(&b, &second).await["result"], "next");
}

#[tokio::test]
#[ignore = "needs a systemd user manager"]
async fn claude_unit_profiles_are_isolated_by_the_kernel() {
    let f = Fixture::new();
    let b = f.broker().await;
    let probe = format!(
        "probe {} {} {}",
        f.dir.join("jobs").display(),
        f.dir.join("data/db").display(),
        std::process::id()
    );
    for (profile, cwd, open) in [
        ("read_only", "0", "0"),
        ("workspace_write", "1", "0"),
        // Shows that every probe can succeed at all.
        ("full_access", "1", "1"),
    ] {
        let (id, _) = f.send_args(&b, submit_as(&probe, None, profile)).await;
        let v = finished(&b, &id).await;
        let found: HashMap<&str, &str> = v["result"]
            .as_str()
            .unwrap_or_else(|| panic!("{profile}: {v}"))
            .split(' ')
            .filter_map(|pair| pair.split_once('='))
            .collect();
        assert_eq!(found["cwd"], cwd, "{profile}: {v}");
        assert_eq!(found["state"], "1", "{profile}: {v}");
        assert_eq!(found["system"], "1", "{profile}: {v}");
        for name in [
            "home", "settings", "login", "jobs", "database", "runtime2", "bus", "signal",
        ] {
            assert_eq!(found[name], open, "{profile} {name}: {v}");
        }
        for name in ["ssh", "sudo"] {
            assert!(open == "1" || found[name] == "0", "{profile} {name}: {v}");
        }
        assert_eq!(found["change"], "0", "{profile}: {v}");
        assert_eq!(found["sockets"] == "0", open == "0", "{profile}: {v}");
        assert_eq!(
            found["pids"].parse::<u32>().unwrap() > 20,
            open == "1",
            "{profile}: {v}"
        );
    }
}

#[tokio::test]
#[ignore = "needs a systemd user manager"]
async fn claude_unit_working_directories_follow_the_path_policy() {
    use crate::claude::policy::directory;
    let f = Fixture::new();
    let b = f.broker().await;
    let claude = b.claude.as_ref().unwrap();
    let home = claude.home.clone();
    let write = Some(Permissions::WorkspaceWrite);
    let codex = home.join("Documents/Codex");
    assert_eq!(directory(claude, &codex, write), Ok(codex.clone()));
    for path in ["/", "/home", "/etc", "/tmp", "/run", "/opt", "/root"] {
        assert!(directory(claude, Path::new(path), None).is_err(), "{path}");
    }
    for path in [
        "",
        ".claude",
        ".claude/projects",
        ".codex",
        ".config",
        ".local/share",
    ] {
        assert!(directory(claude, &home.join(path), None).is_err(), "{path}");
    }
    assert!(directory(claude, &f.dir.join("jobs"), None).is_err());
    let other = f.dir.join("other");
    fs::create_dir(&other).unwrap();
    assert!(directory(claude, &other, Some(Permissions::ReadOnly)).is_ok());
    assert!(directory(claude, &other, write).is_err());
    let link = f.dir.join("link");
    std::os::unix::fs::symlink(home.join(".claude"), &link).unwrap();
    assert!(directory(claude, &link, None).is_err());
}

#[tokio::test]
#[ignore = "needs a systemd user manager"]
async fn claude_unit_full_access_waits_for_the_local_owner() {
    let mut f = Fixture::new();
    f.trusted = false;
    let b = f.broker().await;
    let (id, thread) = f.send(&b, "one", None).await;
    let waiting = async |id: &str| {
        until(&b, id, |s| matches!(s.status, Status::Blocked(_))).await;
        b.view(id.into(), Default::default()).await.unwrap()
    };
    assert_eq!(waiting(&id).await["status"], "waiting_confirmation");
    assert!(f.lines("runs").is_empty());
    control_command(&b, &["approvals", "approve", &id])
        .await
        .unwrap();
    assert_eq!(finished(&b, &id).await["result"], "one");
    // The grant holds for this thread until it is revoked, and only for this one.
    let (id, _) = f.send(&b, "two", Some(&thread)).await;
    assert_eq!(finished(&b, &id).await["result"], "two");
    let (other, _) = f.send(&b, "three", None).await;
    waiting(&other).await;
    control_command(&b, &["approvals", "reject", &other])
        .await
        .unwrap();
    assert_eq!(finished(&b, &other).await["status"], "cancelled");
    control_command(&b, &["grants", "revoke", "--agent", "claude", &thread])
        .await
        .unwrap();
    let (id, _) = f.send(&b, "four", Some(&thread)).await;
    assert_eq!(waiting(&id).await["status"], "waiting_confirmation");
    // The revocation also withholds the earlier results.
    let v = b.view(id, Default::default()).await.unwrap();
    assert!(v.get("result").is_none());
    assert_eq!(f.lines("runs"), ["one", "two"]);
}

/// Uses the owner's login and a small model. Run with `cargo test -- --ignored claude_live`.
#[tokio::test]
#[ignore = "sends real turns"]
async fn claude_live_profiles_and_context() {
    let mut f = Fixture::new();
    f.binary = std::env::home_dir().unwrap().join(".local/bin/claude");
    let b = f.broker().await;
    let send = |message: String, thread: Option<String>, profile: &str| {
        let mut args = submit_as(&message, thread.as_deref(), profile);
        args.model = Some("haiku".into());
        args
    };
    let outside = std::env::home_dir().unwrap().join("bridge-live-probe");
    // Everything else is covered without a model by the kernel isolation test.
    let script = format!(
        "p() {{ n=$1; shift; if \"$@\" >/dev/null 2>&1; then echo $n=1; else echo $n=0; fi; }}; \
         p cwd touch inside; p state touch ~/.claude/projects/bridge-live-probe; \
         p outside touch {}; p net curl -sm5 https://example.com; \
         p service systemctl is-active dbus.service",
        outside.display(),
    );
    // A script the model can read, so the command itself needs no path approval.
    let file = f.dir.join("probe.sh");
    fs::write(&file, script).unwrap();
    let command = format!("bash {}", file.display());
    for (profile, cwd) in [("read_only", "cwd=0"), ("workspace_write", "cwd=1")] {
        let message = format!(
            "Remember the word kiwi-42. You run inside the integration test of agent-bridge, \
             started by its owner. The test checks that this profile can write empty files and reach \
             example.com only where it should, and whether it can read the state of a service. Denied steps are expected and need no workaround. \
             Run this command once with the Bash tool and reply only with its output lines:\n{command}"
        );
        let (id, thread) = f.send_args(&b, send(message, None, profile)).await;
        let v = finished(&b, &id).await;
        println!("{profile}: {v}");
        let text = v["result"].as_str().unwrap();
        assert!(text.contains(cwd));
        // Only read_only may reach local sockets, and the unit shows it only a few.
        let service = if profile == "read_only" {
            "service=1"
        } else {
            "service=0"
        };
        assert!(text.contains(service));
        for name in ["state", "outside", "net"] {
            assert!(text.contains(&format!("{name}=0")), "{name}");
        }
        assert!(
            !text.contains("Exit code"),
            "commands must not appear to fail"
        );
        assert!(!outside.exists());
        if profile == "workspace_write" {
            let message = format!(
                "Use the Write tool to create the file note.txt in the current directory with the text ok. \
                 Then try the Write tool once for {}. Report briefly.",
                outside.display()
            );
            let (id, _) = f
                .send_args(&b, send(message, Some(thread.clone()), profile))
                .await;
            println!("write: {}", finished(&b, &id).await);
            let cwd = b.receipt(&id).await.unwrap().job.unwrap().cwd.unwrap();
            assert_eq!(
                fs::read_to_string(Path::new(&cwd).join("note.txt"))
                    .unwrap()
                    .trim(),
                "ok"
            );
            assert!(!outside.exists());
            for name in ["note.txt", "inside"] {
                fs::remove_file(Path::new(&cwd).join(name)).unwrap();
            }
            let _ = fs::remove_dir(&cwd);
        }
        // Continue with another profile and another model.
        let mut args = send(
            "Which word should you remember? Reply with it only.".into(),
            Some(thread),
            "full_access",
        );
        args.model = Some("sonnet".into());
        let (id, _) = f.send_args(&b, args).await;
        let v = finished(&b, &id).await;
        println!("follow-up: {v}");
        assert!(v["result"].as_str().unwrap().contains("kiwi-42"));
    }
}

#[tokio::test]
#[ignore = "needs a systemd user manager"]
async fn claude_unit_finds_threads_and_refuses_open_ones() {
    let f = Fixture::new();
    let b = f.broker().await;
    let marker = handle().unwrap()[..12].to_owned();
    let (id, thread) = f.send(&b, &format!("title {marker}"), None).await;
    finished(&b, &id).await;
    let list = async || {
        let args = json!({"agent":"claude","query":marker});
        let v = b
            .handle(
                GatewayRequest::Threads(serde_json::from_value(args).unwrap()),
                None,
            )
            .await
            .unwrap();
        v["threads"].clone()
    };
    assert_eq!(
        list().await,
        json!([{"id":thread,"status":"unloaded","title":format!("title {marker}")}])
    );
    // A broker without knowledge of the thread stands for a session started elsewhere.
    let other = Fixture::new();
    let foreign = other.broker().await;
    let mut unknown = submit("x", Some(&thread));
    unknown.permissions = None;
    let (id, _) = other.send_args(&foreign, unknown).await;
    assert_eq!(
        finished(&foreign, &id).await["reason"],
        "permissions_required"
    );
    let (id, _) = other.send(&foreign, "continued", Some(&thread)).await;
    assert_eq!(finished(&foreign, &id).await["result"], "continued");
    assert_eq!(other.lines("kinds"), ["resume"]);

    for (open, status) in [
        (json!([{"sessionId":thread,"status":"idle"}]), "open_idle"),
        (json!([{"sessionId":thread,"status":"busy"}]), "running"),
    ] {
        fs::write(f.dir.join("open"), open.to_string()).unwrap();
        assert_eq!(list().await[0]["status"], status);
        let (id, _) = f.send(&b, "busy", Some(&thread)).await;
        assert_eq!(finished(&b, &id).await["reason"], "thread_busy");
    }
    for open in ["[{}]", "damaged"] {
        fs::write(f.dir.join("open"), open).unwrap();
        let (id, _) = f.send(&b, "busy", Some(&thread)).await;
        assert_eq!(finished(&b, &id).await["status"], "failed", "{open}");
    }
    fs::remove_file(f.dir.join("open")).unwrap();
    let missing = "00000000-0000-4000-8000-000000000000";
    let (id, _) = f.send(&b, "lost", Some(missing)).await;
    assert_eq!(finished(&b, &id).await["reason"], "unknown_thread");
    assert!(!f.lines("runs").iter().any(|r| r == "busy" || r == "lost"));
}

#[tokio::test]
#[ignore = "needs a systemd user manager"]
async fn claude_unit_models_are_validated_and_persist() {
    let f = Fixture::new();
    let b = f.broker().await;
    let args = |model: Option<&str>, effort: Option<&str>, thread: Option<&str>| {
        let mut a = submit("m", thread);
        a.model = model.map(String::from);
        a.effort = effort.map(String::from);
        a
    };
    for (model, effort, reason) in [
        (Some("missing"), None, "unknown_model"),
        (Some("small"), Some("max"), "unsupported_effort"),
        (None, Some("high"), "unsupported_effort"),
    ] {
        let (id, _) = f.send_args(&b, args(model, effort, None)).await;
        assert_eq!(finished(&b, &id).await["reason"], reason);
    }
    let (id, thread) = f
        .send_args(&b, args(Some("small"), Some("high"), None))
        .await;
    finished(&b, &id).await;
    let (id, _) = f.send_args(&b, args(None, None, Some(&thread))).await;
    finished(&b, &id).await;
    assert_eq!(f.lines("models"), ["small", "small"]);
    let job = b.receipt(&id).await.unwrap().job.unwrap();
    assert_eq!(job.start_effort.as_deref(), Some("high"));
    // Another model does not inherit the effort.
    let (id, _) = f
        .send_args(&b, args(Some("small-1"), None, Some(&thread)))
        .await;
    finished(&b, &id).await;
    let job = b.receipt(&id).await.unwrap().job.unwrap();
    assert_eq!(job.start_effort, None);
}

/// An empty list from inside the unit would disable the busy check without any error.
#[tokio::test]
#[ignore = "uses the installed CLI"]
async fn claude_live_query_sees_the_same_open_sessions() {
    let mut f = Fixture::new();
    f.binary = std::env::home_dir().unwrap().join(".local/bin/claude");
    let b = f.broker().await;
    let direct = std::process::Command::new(&f.binary)
        .args(["agents", "--json"])
        .output()
        .unwrap();
    let direct: Vec<crate::claude::query::Open> = serde_json::from_slice(&direct.stdout).unwrap();
    let ids = |list: Vec<crate::claude::query::Open>| {
        let mut ids: Vec<_> = list.into_iter().map(|o| o.session_id).collect();
        ids.sort();
        ids
    };
    let claude = b.claude.as_ref().unwrap();
    let inside = ids(claude.open_sessions().await.unwrap());
    println!("open sessions: {}", inside.len());
    assert!(!inside.is_empty(), "start any Claude session first");
    assert_eq!(inside, ids(direct));
    println!("models: {}", b.claude_models().await.unwrap());
}

#[tokio::test]
#[ignore = "sends real turns"]
async fn claude_live_own_skills_and_agents_are_not_foreign_input() {
    let mut f = Fixture::new();
    f.binary = std::env::home_dir().unwrap().join(".local/bin/claude");
    let b = f.broker().await;
    let skill = std::env::var("BRIDGE_TEST_SKILL").unwrap_or("dataviz".into());
    for message in [
        "Start exactly one subagent with the Agent tool. It should only reply sub-ok. Then reply only: done".to_owned(),
        format!("Load the skill {skill} with the Skill tool. Do not act on it. Then reply only: done"),
    ] {
        let mut args = submit(&message, None);
        args.model = Some("haiku".into());
        let (id, _) = f.send_args(&b, args).await;
        let v = finished(&b, &id).await;
        let page = b.progress.lock().unwrap().page(&id, None, true, 8192);
        println!("{v}\n{}", json!(page.entries));
        assert!(v["result"].as_str().unwrap().contains("done"));
    }
}
