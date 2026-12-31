//! Command line, environment and unit settings of a turn for each permission profile.
use super::{
    Claude, control,
    output::Init,
    unit::{Command, Properties},
};
use crate::gateway::Permissions;
use serde_json::{Value, json};
use std::{
    path::{Path, PathBuf},
    time::{SystemTime, UNIX_EPOCH},
};
use zbus::Variant;

pub struct Turn<'a> {
    pub id: &'a str,
    pub session: &'a str,
    pub new_session: bool,
    /// Title of a new session. Claude gives none to `-p` sessions by itself.
    pub title: Option<&'a str>,
    pub cwd: &'a str,
    pub model: Option<&'a str>,
    pub effort: Option<&'a str>,
    pub profile: Permissions,
}

/// Claude's permission mode, or an error for a profile that is not released.
pub fn mode(profile: Permissions) -> Result<&'static str, &'static str> {
    match profile {
        Permissions::FullAccess => Ok("bypassPermissions"),
        Permissions::ReadOnly => Ok("dontAsk"),
        Permissions::WorkspaceWrite => Ok("acceptEdits"),
        Permissions::Default => Err("permissions_required"),
    }
}

/// Compare what Claude reports with what was requested. Detects, does not prevent.
pub fn matches(init: &Init, cwd: &str, profile: Permissions) -> bool {
    init.cwd == cwd && Ok(init.mode.as_str()) == mode(profile) && init.mcp_servers == 0
}

/// Directories under ~/.claude that a session needs. Settings, skills, plugins and the
/// login stay read-only.
const STATE: [&str; 9] = [
    "projects",
    "sessions",
    "session-env",
    "file-history",
    "shell-snapshots",
    "state",
    "cache",
    "debug",
    "backups",
];
/// Logins of other programs, relative to the home directory.
pub(crate) const LOGINS: [&str; 11] = [
    ".ssh",
    ".gnupg",
    ".aws",
    ".netrc",
    ".npmrc",
    ".git-credentials",
    ".config/gh",
    ".config/gcloud",
    ".cargo/credentials.toml",
    ".codex/auth.json",
    ".gemini/antigravity-cli",
];
/// Resolve a working directory and decide whether the profile may use it.
pub fn directory(
    claude: &Claude,
    path: &Path,
    profile: Option<Permissions>,
) -> Result<PathBuf, &'static str> {
    crate::workspace::path_allowed(
        &claude.home,
        &claude.hidden,
        &claude.config.workspace_roots,
        path,
        profile,
    )
}

/// Seconds a restricted turn may run on the stored login. It cannot save a renewed one,
/// and a renewal that gets lost could sign the owner out.
fn login_time(claude: &Claude) -> Result<u64, &'static str> {
    const MARGIN: u64 = 30 * 60;
    let raw = std::fs::read(claude.home.join(".claude/.credentials.json"))
        .map_err(|_| "login_unavailable")?;
    let login: Value = serde_json::from_slice(&raw).map_err(|_| "login_unavailable")?;
    let expires = login["claudeAiOauth"]["expiresAt"]
        .as_u64()
        .ok_or("login_unavailable")?
        / 1000;
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(u64::MAX, |t| t.as_secs());
    expires
        .checked_sub(now)
        .and_then(|left| left.checked_sub(MARGIN))
        .filter(|left| *left >= 60)
        .ok_or("login_renewal_required")
}

/// Kernel isolation of every unit that is not `full_access`.
fn restricted(
    claude: &Claude,
    workspace: Option<&str>,
    see_processes: bool,
) -> Result<Properties, &'static str> {
    let text = |path: PathBuf| path.to_str().map(String::from).ok_or("invalid_path");
    let optional = |path: PathBuf| text(path).map(|p| format!("-{p}"));
    let mut writable = STATE
        .iter()
        .map(|name| optional(claude.home.join(".claude").join(name)))
        .collect::<Result<Vec<_>, _>>()?;
    writable.extend(workspace.map(String::from));
    let hidden = LOGINS
        .iter()
        .map(|name| claude.home.join(name))
        .chain(claude.hidden.iter().cloned())
        .chain(["/root".into()])
        .map(optional)
        .collect::<Result<Vec<_>, _>>()?;
    Ok(vec![
        ("NoNewPrivileges", Variant::from(true)),
        ("PrivateUsers", Variant::from(true)),
        (
            "PrivatePIDs",
            Variant::from(if see_processes { "no" } else { "yes" }),
        ),
        ("PrivateTmp", Variant::from(true)),
        ("ProtectSystem", Variant::from("strict")),
        ("ProtectHome", Variant::from("read-only")),
        ("ReadWritePaths", Variant::from(writable)),
        ("InaccessiblePaths", Variant::from(hidden)),
    ])
}

/// Runs a restricted command with an almost empty `/run`. Databases, SSH and other services
/// have sockets there that accept connections from any user. Changes through the system bus
/// need an administrator's authentication. systemd's own mount options cannot do this,
/// because it applies them to the privileged helpers too, which then fail to start.
fn without_sockets(command: Vec<String>) -> Vec<String> {
    [
        "/usr/bin/bwrap",
        "--die-with-parent",
        "--dev-bind",
        "/",
        "/",
        "--tmpfs",
        "/run",
        "--ro-bind",
        "/run/dbus",
        "/run/dbus",
        "--ro-bind",
        "/run/systemd/system",
        "/run/systemd/system",
        "--ro-bind-try",
        "/run/systemd/resolve",
        "/run/systemd/resolve",
        "--remount-ro",
        "/run",
        "--",
    ]
    .map(String::from)
    .into_iter()
    .chain(command)
    .collect()
}

fn settings(turn: &Turn<'_>) -> Value {
    // Applies to every profile: only the request itself may give input to the turn.
    let mut settings = json!({
        "crossSessionInbound": "refuse",
        "permissions": {"deny": ["SendMessage", "ListAgents", "Monitor"]},
    });
    if turn.profile == Permissions::FullAccess {
        return settings;
    }
    settings["disableAllHooks"] = json!(true);
    settings["autoMemoryEnabled"] = json!(false);
    settings["permissions"]["allow"] = json!(["Bash", "Read", "Glob", "Grep"]);
    settings["permissions"]["deny"]
        .as_array_mut()
        .expect("deny list")
        .push(json!("Read(~/.claude/.credentials.json)"));
    // The sandbox would allow writes to the working directory. For read_only the unit
    // mounts it read-only. Denying "/" here as well would break Claude's own files in the
    // private /tmp, and every command would appear to fail.
    settings["sandbox"] = json!({
        "enabled": true,
        "failIfUnavailable": true,
        "allowUnsandboxedCommands": false,
        "autoAllowBashIfSandboxed": true,
        "network": {"allowedDomains": []},
    });
    if turn.profile == Permissions::ReadOnly {
        // Lets systemctl read service states. The unit limits which sockets exist.
        settings["sandbox"]["network"]["allowAllUnixSockets"] = json!(true);
    }
    settings
}

fn arguments(turn: &Turn<'_>) -> Result<Vec<String>, &'static str> {
    let settings = settings(turn);
    let mut list: Vec<String> = [
        "-p",
        "--output-format",
        "stream-json",
        "--verbose",
        "--strict-mcp-config",
        "--permission-prompts",
        "none",
        "--permission-mode",
        mode(turn.profile)?,
        "--settings",
        &settings.to_string(),
        if turn.new_session {
            "--session-id"
        } else {
            "--resume"
        },
        turn.session,
    ]
    .map(String::from)
    .into();
    let tools = match turn.profile {
        Permissions::ReadOnly => Some("Bash,Read,Glob,Grep"),
        Permissions::WorkspaceWrite => Some("Bash,Read,Glob,Grep,Edit,Write"),
        _ => None,
    };
    if let Some(tools) = tools {
        // Settings of a project could loosen the profile.
        list.extend(["--tools", tools, "--setting-sources", "user"].map(String::from));
    }
    // A title could look like an option, so it is joined with its flag.
    if let Some(title) = turn.title.filter(|_| turn.new_session) {
        list.push(format!("--name={title}"));
    }
    for (flag, value) in [("--model", turn.model), ("--effort", turn.effort)] {
        if let Some(value) = value {
            list.extend([flag.into(), value.into()]);
        }
    }
    Ok(list)
}

fn environment(home: &str) -> Vec<String> {
    vec![
        format!("HOME={home}"),
        format!("PATH={home}/.local/bin:/usr/local/bin:/usr/bin"),
        "ENABLE_CLAUDEAI_MCP_SERVERS=false".into(),
        "CLAUDE_CODE_DISABLE_BACKGROUND_TASKS=1".into(),
        "CLAUDE_CODE_DISABLE_CRON=1".into(),
        "DISABLE_AUTOUPDATER=1".into(),
    ]
}

/// The turn uses the owner's stored login, whatever the user manager inherited.
fn unset() -> Vec<String> {
    [
        "ANTHROPIC_API_KEY",
        "ANTHROPIC_AUTH_TOKEN",
        "ANTHROPIC_BASE_URL",
        "CLAUDECODE",
    ]
    .map(String::from)
    .into()
}

fn text(path: &Path) -> Result<String, &'static str> {
    path.to_str().map(String::from).ok_or("invalid_path")
}

/// Follow the launcher link now, an update must not change a starting unit.
fn binary(claude: &Claude) -> Result<String, &'static str> {
    text(
        &claude
            .config
            .binary
            .canonicalize()
            .map_err(|_| "claude_unavailable")?,
    )
}

/// Unit settings for a CLI call without a model turn.
pub fn query_properties(
    claude: &Claude,
    arguments: &[&str],
    dir: &Path,
    see_processes: bool,
) -> Result<Properties, &'static str> {
    let binary = binary(claude)?;
    let mut command = vec![binary];
    command.extend(arguments.iter().map(|a| a.to_string()));
    let command = without_sockets(command);
    let main: Vec<Command> = vec![(command[0].clone(), command, vec!["no-env-expand".into()])];
    let mut list = vec![
        (
            "Description",
            Variant::from("MCP Coding Agent Bridge Claude query"),
        ),
        ("Type", Variant::from("exec")),
        ("CollectMode", Variant::from("inactive-or-failed")),
        ("RuntimeMaxUSec", Variant::from(20_000_000_u64)),
        ("TimeoutStopUSec", Variant::from(5_000_000_u64)),
        ("MemoryMax", Variant::from(1_u64 << 30)),
        ("TasksMax", Variant::from(128_u64)),
        ("UMask", Variant::from(0o077_u32)),
        ("WorkingDirectory", Variant::from("/")),
        (
            "Environment",
            Variant::from(environment(&text(&claude.home)?)),
        ),
        ("UnsetEnvironment", Variant::from(unset())),
        (
            "StandardInputFile",
            Variant::from(text(&dir.join(control::MESSAGE))?),
        ),
        (
            "StandardOutputFileToAppend",
            Variant::from(text(&dir.join(control::OUTPUT))?),
        ),
        (
            "StandardErrorFileToAppend",
            Variant::from(text(&dir.join(control::ERRORS))?),
        ),
        ("ExecStartEx", Variant::from(main)),
    ];
    list.extend(restricted(claude, None, see_processes)?);
    Ok(list)
}

pub fn properties(
    claude: &Claude,
    turn: &Turn<'_>,
    dir: &Path,
) -> Result<Properties, &'static str> {
    let binary = binary(claude)?;
    let helper = text(&claude.helper)?;
    let base = text(&claude.config.jobs)?;
    let home = text(&claude.home)?;
    let mut runtime = claude.config.runtime_max;
    let mut isolation = Properties::new();
    if turn.profile != Permissions::FullAccess {
        runtime = runtime.min(login_time(claude)?);
        let workspace = (turn.profile == Permissions::WorkspaceWrite).then_some(turn.cwd);
        isolation = restricted(claude, workspace, false)?;
    }
    // Without this flag systemd would expand `$NAME` inside arguments.
    let literal = "no-env-expand".to_string();
    let hook = |command: &str| -> Vec<Command> {
        vec![(
            helper.clone(),
            vec![helper.clone(), command.into(), base.clone(), turn.id.into()],
            vec!["privileged".into(), literal.clone()],
        )]
    };
    let mut command = vec![binary];
    command.extend(arguments(turn)?);
    if turn.profile != Permissions::FullAccess {
        command = without_sockets(command);
    }
    let main: Vec<Command> = vec![(command[0].clone(), command, vec![literal.clone()])];
    let mut list = vec![
        (
            "Description",
            Variant::from("MCP Coding Agent Bridge Claude turn"),
        ),
        ("Type", Variant::from("exec")),
        ("CollectMode", Variant::from("inactive-or-failed")),
        ("KillMode", Variant::from("control-group")),
        ("TimeoutStopUSec", Variant::from(30_000_000_u64)),
        (
            "RuntimeMaxUSec",
            Variant::from(runtime.saturating_mul(1_000_000)),
        ),
        ("MemoryMax", Variant::from(2_u64 << 30)),
        ("TasksMax", Variant::from(512_u64)),
        ("UMask", Variant::from(0o077_u32)),
        ("WorkingDirectory", Variant::from(turn.cwd.to_owned())),
        ("Environment", Variant::from(environment(&home))),
        ("UnsetEnvironment", Variant::from(unset())),
        (
            "StandardInputFile",
            Variant::from(text(&dir.join(control::MESSAGE))?),
        ),
        (
            "StandardOutputFileToAppend",
            Variant::from(text(&dir.join(control::OUTPUT))?),
        ),
        (
            "StandardErrorFileToAppend",
            Variant::from(text(&dir.join(control::ERRORS))?),
        ),
        ("ExecStartPreEx", Variant::from(hook("claude-begin"))),
        ("ExecStartEx", Variant::from(main)),
        ("ExecStopPostEx", Variant::from(hook("claude-finish"))),
    ];
    list.extend(isolation);
    Ok(list)
}

#[test]
fn restricted_hides_antigravity_cli() {
    let claude = Claude {
        config: super::Config {
            binary: PathBuf::from("/usr/bin/true"),
            jobs: PathBuf::from("/tmp/jobs"),
            enabled: true,
            max_parallel: 1,
            runtime_max: 60,
            workspace_roots: Vec::new(),
        },
        units: super::unit::Units::new(1000),
        helper: PathBuf::from("/usr/bin/true"),
        home: PathBuf::from("/home/runner"),
        hidden: Vec::new(),
        queries: tokio::sync::Semaphore::new(1),
        models: tokio::sync::Mutex::new(None),
    };
    let props = restricted(&claude, None, false).unwrap();
    let hidden: Vec<String> = props
        .into_iter()
        .find(|(key, _)| *key == "InaccessiblePaths")
        .unwrap()
        .1
        .try_into()
        .unwrap();
    assert!(
        hidden
            .iter()
            .any(|p| p == "-/home/runner/.gemini/antigravity-cli")
    );
}
