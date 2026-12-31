//! Command line, environment, and systemd unit settings for Antigravity turns and helpers.
use super::{Antigravity, output::Init};
use crate::{
    claude::{
        control,
        unit::{Command, Properties},
    },
    gateway::Permissions,
};
use serde_json::{Value, json};
use std::{
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
};
use zbus::Variant;

/// Non-Gemini credential paths hidden from restricted Antigravity units.
/// Unlike Claude's `LOGINS`, `.gemini/antigravity-cli` is NOT listed here so
/// `agy-launch` and `bwrap` can read the OAuth credential and bind state directories.
const LOGINS: [&str; 11] = [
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
    ".claude",
];

const STATE_DIRS: [&str; 5] = [
    "conversations",
    "brain",
    "annotations",
    "presence",
    "media_cas",
];

pub struct Turn<'a> {
    pub id: &'a str,
    pub conversation_id: Option<&'a str>,
    pub cwd: &'a str,
    pub model: Option<&'a str>,
    pub effort: Option<&'a str>,
    pub profile: Permissions,
    pub runtime_secs: u64,
}

/// Expected `init.permission_mode` reported by `agy` for each profile.
pub fn mode(profile: Permissions) -> Result<&'static str, &'static str> {
    match profile {
        Permissions::FullAccess => Ok("always-proceed"),
        Permissions::ReadOnly | Permissions::WorkspaceWrite => Ok("proceed-in-sandbox"),
        Permissions::Default => Err("permissions_required"),
    }
}

/// Compare what `agy` reports in `init` with what the broker requested.
/// Note: `call_mcp_tool` is a built-in dispatcher tool in `init.tools`; per-server
/// `mcp__*` tools must never appear.
pub fn matches(init: &Init, cwd: &str, profile: Permissions) -> bool {
    init.cwd == cwd
        && Ok(init.permission_mode.as_str()) == mode(profile)
        && !init.tools.iter().any(|tool| tool.starts_with("mcp__"))
}

pub fn directory(
    agy: &Antigravity,
    path: &Path,
    profile: Option<Permissions>,
) -> Result<PathBuf, &'static str> {
    crate::workspace::path_allowed(
        &agy.home,
        &agy.hidden,
        &agy.config.workspace_roots,
        path,
        profile,
    )
}

pub(crate) fn token_path(agy: &Antigravity) -> PathBuf {
    agy.home
        .join(".gemini/antigravity-cli/antigravity-oauth-token")
}

/// Validate that the configured `agy` binary is a regular executable owned by
/// the current user or root and not group/world-writable.
pub(crate) fn binary(agy: &Antigravity) -> Result<String, &'static str> {
    let real = agy
        .config
        .binary
        .canonicalize()
        .map_err(|_| "antigravity_unavailable")?;
    let meta = std::fs::metadata(&real).map_err(|_| "antigravity_unavailable")?;
    let euid = rustix::process::geteuid().as_raw();
    if !meta.is_file()
        || (meta.uid() != euid && meta.uid() != 0)
        || meta.mode() & 0o022 != 0
        || meta.mode() & 0o111 == 0
    {
        return Err("antigravity_unavailable");
    }
    text(&real)
}

fn text(path: &Path) -> Result<String, &'static str> {
    path.to_str().map(String::from).ok_or("invalid_path")
}

fn settings(agy: &Antigravity, profile: Permissions) -> Value {
    if profile == Permissions::FullAccess {
        return json!({
            "sharedServer": "off",
            "artifactReviewPolicy": "always-proceed",
            "modelProvider": "",
            "permissions": {
                "deny": ["mcp(*)"],
            },
        });
    }
    let token = token_path(agy).display().to_string();
    let mut deny = vec![
        "mcp(*)".to_string(),
        "read_url(*)".to_string(),
        "execute_url(*)".to_string(),
        "download_url(*)".to_string(),
        format!("read_file({token})"),
    ];
    if profile == Permissions::ReadOnly {
        deny.insert(0, "write_file(*)".to_string());
    }
    // Deliberately do NOT add `command(*)` to `allow`: `proceed-in-sandbox` runs
    // sandboxed commands automatically and blocks unsandboxed execution in headless mode.
    let mut obj = json!({
        "agentMode": if profile == Permissions::WorkspaceWrite { "accept-edits" } else { "" },
        "toolPermission": "proceed-in-sandbox",
        "enableTerminalSandbox": true,
        "allowNonWorkspaceAccess": false,
        "artifactReviewPolicy": "always-proceed",
        "sharedServer": "off",
        "modelProvider": "",
        "trustedWorkspaces": [],
        "useG1Credits": agy.config.use_g1_credits,
        "permissions": {
            "deny": deny,
        },
    });
    if profile == Permissions::ReadOnly {
        obj["permissions"]["allow"] = json!(["read_file(*)"]);
    }
    obj
}

fn cli_arguments(agy: &Antigravity, turn: &Turn<'_>) -> Result<Vec<String>, &'static str> {
    let settings = settings(agy, turn.profile);
    let mut args: Vec<String> = [
        "--no-server",
        "--disable-slash-commands",
        "--input-format",
        "stream-json",
        "--output-format",
        "stream-json",
        "--log-file",
        "/tmp/agy.log",
        "--settings",
        &settings.to_string(),
    ]
    .map(String::from)
    .into();
    match turn.profile {
        Permissions::ReadOnly => args.push("--sandbox".into()),
        Permissions::WorkspaceWrite => {
            args.extend(["--sandbox", "--mode", "accept-edits"].map(String::from))
        }
        Permissions::FullAccess => args.push("--dangerously-skip-permissions".into()),
        Permissions::Default => return Err("permissions_required"),
    }
    if let Some(cid) = turn.conversation_id {
        args.extend(["--conversation".into(), cid.into()]);
    }
    if let Some(model) = turn.model {
        args.extend(["--model".into(), model.into()]);
    }
    if let Some(effort) = turn.effort {
        args.extend(["--effort".into(), effort.into()]);
    }
    Ok(args)
}

fn environment(home: &str) -> Vec<String> {
    vec![
        format!("HOME={home}"),
        format!("PATH={home}/.local/bin:/usr/local/bin:/usr/bin"),
    ]
}

fn unset() -> Vec<String> {
    [
        "GEMINI_API_KEY",
        "GOOGLE_API_KEY",
        "GOOGLE_APPLICATION_CREDENTIALS",
        "GOOGLE_CLOUD_PROJECT",
        "ANTIGRAVITY_LS_ADDRESS",
        "ANTIGRAVITY_CSRF_TOKEN",
        "ANTIGRAVITY_CONVERSATION_ID",
        "ANTIGRAVITY_PROJECT_ID",
        "CLAUDECODE",
    ]
    .map(String::from)
    .into()
}

fn inaccessible(agy: &Antigravity) -> Result<Vec<String>, &'static str> {
    let optional = |path: PathBuf| text(&path).map(|p| format!("-{p}"));
    LOGINS
        .iter()
        .map(|name| agy.home.join(name))
        .chain(agy.hidden.iter().cloned())
        .chain(["/root".into()])
        .map(optional)
        .collect()
}

fn restricted(
    agy: &Antigravity,
    rw_extra: Option<&str>,
    bind_state: bool,
    see_processes: bool,
    load_token: bool,
) -> Result<Properties, &'static str> {
    let mut writable = Vec::new();
    if bind_state {
        for name in STATE_DIRS {
            writable.push(format!(
                "-{}",
                text(&agy.home.join(".gemini/antigravity-cli").join(name))?
            ));
        }
    }
    if let Some(extra) = rw_extra {
        writable.push(extra.to_owned());
    }
    let mut list = vec![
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
        ("InaccessiblePaths", Variant::from(inaccessible(agy)?)),
    ];
    if load_token {
        let cred = vec![(String::from("oauth"), text(&token_path(agy))?)];
        list.push(("LoadCredential", Variant::from(cred)));
    }
    Ok(list)
}

fn helper_base_properties(
    agy: &Antigravity,
    description: &'static str,
    dir: &Path,
    command: Vec<String>,
) -> Result<Properties, &'static str> {
    let main: Vec<Command> = vec![(command[0].clone(), command, vec!["no-env-expand".into()])];
    Ok(vec![
        ("Description", Variant::from(description)),
        ("Type", Variant::from("exec")),
        ("CollectMode", Variant::from("inactive-or-failed")),
        ("RuntimeMaxUSec", Variant::from(20_000_000_u64)),
        ("TimeoutStopUSec", Variant::from(5_000_000_u64)),
        ("MemoryMax", Variant::from(1_u64 << 30)),
        ("TasksMax", Variant::from(128_u64)),
        ("UMask", Variant::from(0o077_u32)),
        ("WorkingDirectory", Variant::from("/")),
        ("Environment", Variant::from(environment(&text(&agy.home)?))),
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
    ])
}

/// Helper unit for `agy models` (uses Antigravity's own hide list and `agy-launch`).
pub fn models_properties(agy: &Antigravity, dir: &Path) -> Result<Properties, &'static str> {
    let helper = text(&agy.helper)?;
    let home = text(&agy.home)?;
    let bin = binary(agy)?;
    let settings_json = settings(agy, Permissions::ReadOnly).to_string();
    let command = vec![
        helper,
        "agy-launch".into(),
        "restricted".into(),
        home,
        "/".into(),
        "0".into(),
        settings_json,
        "--".into(),
        bin,
        "models".into(),
    ];
    let mut list = helper_base_properties(
        agy,
        "MCP Coding Agent Bridge Antigravity models query",
        dir,
        command,
    )?;
    list.extend(restricted(agy, None, false, false, true)?);
    Ok(list)
}

/// Helper unit that returns only `token.expiry` as unix epoch seconds.
pub fn expiry_properties(agy: &Antigravity, dir: &Path) -> Result<Properties, &'static str> {
    let command = vec![
        text(&agy.helper)?,
        "agy-launch".into(),
        "expiry".into(),
        text(&agy.home)?,
    ];
    let mut list = helper_base_properties(
        agy,
        "MCP Coding Agent Bridge Antigravity token expiry query",
        dir,
        command,
    )?;
    list.extend(restricted(agy, None, false, false, true)?);
    Ok(list)
}

/// Helper unit that refreshes the token in a private tmpfs and compare-and-swaps it back.
pub fn refresh_properties(agy: &Antigravity, dir: &Path) -> Result<Properties, &'static str> {
    let command = vec![
        text(&agy.helper)?,
        "agy-launch".into(),
        "refresh".into(),
        text(&agy.home)?,
        binary(agy)?,
    ];
    let gem = text(&agy.home.join(".gemini/antigravity-cli"))?;
    let mut list = helper_base_properties(
        agy,
        "MCP Coding Agent Bridge Antigravity token refresh",
        dir,
        command,
    )?;
    list.extend(restricted(agy, Some(&gem), false, false, false)?);
    Ok(list)
}

/// Helper unit that reads `/proc/locks` and `conversation_summaries.db` with real WAL access.
pub fn inspect_properties(agy: &Antigravity, dir: &Path) -> Result<Properties, &'static str> {
    let command = vec![text(&agy.helper)?, "agy-inspect".into(), text(&agy.home)?];
    let gem = format!("-{}", text(&agy.home.join(".gemini/antigravity-cli"))?);
    let mut list = helper_base_properties(
        agy,
        "MCP Coding Agent Bridge Antigravity session inspect",
        dir,
        command,
    )?;
    list.extend(restricted(agy, Some(&gem), false, true, false)?);
    Ok(list)
}

/// Transient systemd unit properties for one Antigravity turn.
/// Reuses Claude's existing `claude-begin` / `claude-finish` hooks unchanged.
pub fn properties(
    agy: &Antigravity,
    turn: &Turn<'_>,
    dir: &Path,
) -> Result<Properties, &'static str> {
    let bin = binary(agy)?;
    let helper = text(&agy.helper)?;
    let base = text(&agy.config.jobs)?;
    let home = text(&agy.home)?;
    let literal = "no-env-expand".to_string();
    let hook = |command: &str| -> Vec<Command> {
        vec![(
            helper.clone(),
            vec![helper.clone(), command.into(), base.clone(), turn.id.into()],
            vec!["privileged".into(), literal.clone()],
        )]
    };

    let mut agy_args = vec![bin];
    agy_args.extend(cli_arguments(agy, turn)?);
    let (main_cmd, isolation) = if turn.profile == Permissions::FullAccess {
        // Never wrap `full_access` in `bwrap`: unprivileged `bwrap` sets PR_SET_NO_NEW_PRIVS
        // and breaks setuid `sudo`.
        (agy_args, Properties::new())
    } else {
        let settings_json = settings(agy, turn.profile).to_string();
        let mut command = vec![
            helper.clone(),
            "agy-launch".into(),
            "restricted".into(),
            home.clone(),
            turn.cwd.to_owned(),
            "1".into(),
            settings_json,
            "--".into(),
        ];
        command.extend(agy_args);
        let workspace = (turn.profile == Permissions::WorkspaceWrite).then_some(turn.cwd);
        let iso = restricted(agy, workspace, true, false, true)?;
        (command, iso)
    };
    let main: Vec<Command> = vec![(main_cmd[0].clone(), main_cmd, vec![literal.clone()])];
    let mut list = vec![
        (
            "Description",
            Variant::from("MCP Coding Agent Bridge Antigravity turn"),
        ),
        ("Type", Variant::from("exec")),
        ("CollectMode", Variant::from("inactive-or-failed")),
        ("KillMode", Variant::from("control-group")),
        ("TimeoutStopUSec", Variant::from(30_000_000_u64)),
        (
            "RuntimeMaxUSec",
            Variant::from(turn.runtime_secs.saturating_mul(1_000_000)),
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

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture() -> Antigravity {
        Antigravity {
            config: super::super::Config {
                binary: PathBuf::from("/usr/bin/true"),
                jobs: PathBuf::from("/tmp/agy-jobs"),
                enabled: true,
                max_parallel: 2,
                runtime_max: 3600,
                workspace_roots: Vec::new(),
                use_g1_credits: true,
            },
            units: crate::claude::unit::Units::new(1000),
            helper: PathBuf::from("/usr/bin/true"),
            home: PathBuf::from("/home/runner"),
            hidden: vec![PathBuf::from("/var/lib/agent-bridge")],
            queries: tokio::sync::Semaphore::new(2),
            refresh_lock: tokio::sync::Mutex::new(()),
            models: tokio::sync::Mutex::new(None),
        }
    }

    #[test]
    fn antigravity_hides_claude_and_codex_but_not_own_dir() {
        let agy = fixture();
        let list = inaccessible(&agy).unwrap();
        assert!(list.iter().any(|p| p == "-/home/runner/.claude"));
        assert!(list.iter().any(|p| p == "-/home/runner/.codex/auth.json"));
        assert!(list.iter().any(|p| p == "-/root"));
        assert!(!list.iter().any(|p| p.contains(".gemini/antigravity-cli")));
    }

    #[test]
    fn read_only_denies_write_mcp_network_and_token_without_command_wildcard() {
        let agy = fixture();
        let s = settings(&agy, Permissions::ReadOnly);
        let deny: Vec<&str> = s["permissions"]["deny"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(Value::as_str)
            .collect();
        assert!(deny.contains(&"write_file(*)"));
        assert!(deny.contains(&"mcp(*)"));
        assert!(
            deny.contains(
                &"read_file(/home/runner/.gemini/antigravity-cli/antigravity-oauth-token)"
            )
        );
        let allow: Vec<&str> = s["permissions"]["allow"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(Value::as_str)
            .collect();
        assert!(!allow.contains(&"command(*)"));
    }

    #[test]
    fn full_access_keeps_no_bwrap_and_denies_mcp() {
        let agy = fixture();
        let s = settings(&agy, Permissions::FullAccess);
        assert_eq!(s["permissions"]["deny"], json!(["mcp(*)"]));
        let init = Init {
            conversation_id: "11111111-2222-4333-8444-555555555555".into(),
            cwd: "/w".into(),
            model: "m".into(),
            permission_mode: "always-proceed".into(),
            tools: vec!["call_mcp_tool".into(), "run_command".into()],
        };
        assert!(matches(&init, "/w", Permissions::FullAccess));
        let bad = Init {
            tools: vec!["mcp__bridge__send".into()],
            ..init
        };
        assert!(!matches(&bad, "/w", Permissions::FullAccess));
    }
}
