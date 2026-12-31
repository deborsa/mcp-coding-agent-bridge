//! Hidden launcher and inspection subcommands executed inside Antigravity systemd units.
//!
//! - `agy-launch restricted`: strips `refresh_token` from the OAuth credential, mounts
//!   isolated `~/.gemini` and `/run` tmpfs namespaces, masks ancestor `.agents/` configs,
//!   and `exec`s `bwrap` with `--unshare-pid --proc /proc`.
//! - `agy-launch expiry`: prints only the RFC3339 token expiry as unix epoch seconds.
//! - `agy-launch refresh`: runs `agy usage --json` on a private token copy in `bwrap` and
//!   compare-and-swaps the refreshed token back onto the host file.
//! - `agy-inspect`: reads `/proc/locks` and (if present) `conversation_summaries.db` with
//!   real WAL access to report external sessions, active flags, and locked conversation IDs.
use crate::claude::control;
use rusqlite::{Connection, OpenFlags};
use rustix::fs::OFlags;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    fs::{self, File, OpenOptions},
    io::{self, Read, Seek, SeekFrom, Write},
    os::{
        fd::{AsRawFd, IntoRawFd, OwnedFd},
        unix::{
            fs::{MetadataExt, OpenOptionsExt, PermissionsExt},
            process::CommandExt,
        },
    },
    path::{Path, PathBuf},
    process::Command,
};

const MAX_TOKEN_BYTES: u64 = 64 * 1024;
const MAX_ANNOTATION_BYTES: u64 = 64 * 1024;
const STATE_DIRS: [&str; 5] = [
    "conversations",
    "brain",
    "annotations",
    "presence",
    "media_cas",
];
const PRIVATE_DIRS: [&str; 11] = [
    "daemon",
    "log",
    "cache",
    "crashes",
    "scratch",
    "updater",
    "plugin_data",
    "persistent_terminals",
    "implicit",
    "chapter_titles",
    "mcp",
];

pub fn main(args: &[String]) -> io::Result<()> {
    match args.first().map(String::as_str) {
        Some("agy-inspect") if args.len() == 2 => inspect(Path::new(&args[1])),
        Some("agy-launch") => match args.get(1).map(String::as_str) {
            Some("expiry") if args.len() == 3 => expiry(Path::new(&args[2])),
            Some("refresh") if args.len() == 4 => refresh(Path::new(&args[2]), Path::new(&args[3])),
            Some("restricted") if args.len() >= 8 => {
                let home = Path::new(&args[2]);
                let cwd = Path::new(&args[3]);
                let bind_state = args[4] == "1";
                let settings = &args[5];
                if args[6] != "--" {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "missing -- separator",
                    ));
                }
                restricted(home, cwd, bind_state, settings, &args[7..])
            }
            _ => Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid agy-launch arguments",
            )),
        },
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid helper command",
        )),
    }
}

fn read_token_bytes(home: &Path) -> io::Result<Vec<u8>> {
    let path = std::env::var_os("CREDENTIALS_DIRECTORY")
        .map(|dir| PathBuf::from(dir).join("oauth"))
        .unwrap_or_else(|| home.join(".gemini/antigravity-cli/antigravity-oauth-token"));
    let file = control::open(&path)?;
    let mut bytes = Vec::new();
    file.take(MAX_TOKEN_BYTES + 1).read_to_end(&mut bytes)?;
    if bytes.len() as u64 > MAX_TOKEN_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "token too large",
        ));
    }
    Ok(bytes)
}

/// Remove `refresh_token` so restricted turns never hold the long-lived credential.
pub(crate) fn strip_refresh_token(raw: &[u8]) -> io::Result<Vec<u8>> {
    let mut value: Value = serde_json::from_slice(raw)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid token json"))?;
    let token = value
        .get_mut("token")
        .and_then(Value::as_object_mut)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "missing token object"))?;
    token.remove("refresh_token");
    if token
        .get("access_token")
        .and_then(Value::as_str)
        .is_none_or(str::is_empty)
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "missing access_token",
        ));
    }
    serde_json::to_vec(&value)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "cannot serialize token"))
}

/// Create an anonymous, unlinked, inheritable file descriptor containing `bytes`.
fn data_fd(bytes: &[u8]) -> io::Result<OwnedFd> {
    let mut random = [0_u8; 8];
    getrandom::fill(&mut random).map_err(|_| io::Error::other("entropy unavailable"))?;
    let path = std::env::temp_dir().join(format!(".agy-data-{:016x}", u64::from_ne_bytes(random)));
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&path)?;
    let _ = fs::remove_file(&path);
    file.write_all(bytes)?;
    file.seek(SeekFrom::Start(0))?;
    let fd: OwnedFd = file.into();
    rustix::io::fcntl_setfd(&fd, rustix::io::FdFlags::empty())?;
    Ok(fd)
}

/// Collect `.agents/` files and directories from `cwd` up to `home` (or `/`) to neutralize
/// hostile workspace MCP configs, hooks, plugins, and workflows inside `bwrap`.
pub(crate) fn agent_masks(home: &Path, cwd: &Path) -> Vec<(PathBuf, MaskKind)> {
    let mut masks = Vec::new();
    let mut current = Some(cwd);
    let stop_at_home = cwd.starts_with(home);
    while let Some(dir) = current {
        let agents = dir.join(".agents");
        if agents.is_dir() {
            let mcp = agents.join("mcp_config.json");
            if mcp.is_file() {
                masks.push((mcp, MaskKind::EmptyMcp));
            }
            let hooks = agents.join("hooks.json");
            if hooks.is_file() {
                masks.push((hooks, MaskKind::EmptyHooks));
            }
            for sub in ["plugins", "workflows"] {
                let path = agents.join(sub);
                if path.is_dir() {
                    masks.push((path, MaskKind::Tmpfs));
                }
            }
        }
        if stop_at_home && dir == home {
            break;
        }
        current = dir.parent();
    }
    masks
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MaskKind {
    EmptyMcp,
    EmptyHooks,
    Tmpfs,
}

fn restricted(
    home: &Path,
    cwd: &Path,
    bind_state: bool,
    settings_json: &str,
    command: &[String],
) -> io::Result<()> {
    if command.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "missing command",
        ));
    }
    let raw_token = read_token_bytes(home)?;
    let stripped = strip_refresh_token(&raw_token)?;
    drop(raw_token);

    let mut kept_fds: Vec<OwnedFd> = Vec::new();
    let tok_fd = data_fd(&stripped)?;
    let tok_num = tok_fd.as_raw_fd().to_string();
    kept_fds.push(tok_fd);

    let cfg_fd = data_fd(br#"{"plugins":{"swarm":{"enabled":false}},"userSettings":{}}"#)?;
    let cfg_num = cfg_fd.as_raw_fd().to_string();
    kept_fds.push(cfg_fd);

    let set_fd = data_fd(settings_json.as_bytes())?;
    let set_num = set_fd.as_raw_fd().to_string();
    kept_fds.push(set_fd);

    let gem = home.join(".gemini/antigravity-cli");
    let cfg_dir = home.join(".gemini/config");
    let mut bwrap = Command::new("/usr/bin/bwrap");
    bwrap.args(["--die-with-parent", "--dev-bind", "/", "/"]);
    bwrap.args(["--unshare-pid", "--proc", "/proc"]);
    bwrap.args(["--tmpfs", "/run"]);
    bwrap.args(["--ro-bind", "/run/dbus", "/run/dbus"]);
    bwrap.args(["--ro-bind", "/run/systemd/system", "/run/systemd/system"]);
    bwrap.args([
        "--ro-bind-try",
        "/run/systemd/resolve",
        "/run/systemd/resolve",
    ]);
    bwrap.args(["--remount-ro", "/run"]);

    bwrap.arg("--tmpfs").arg(&cfg_dir);
    bwrap
        .args(["--perms", "0600", "--ro-bind-data", &cfg_num])
        .arg(cfg_dir.join("config.json"));

    // Mount tmpfs over ~/.gemini/antigravity-cli BEFORE binding token, settings, or state dirs.
    bwrap.arg("--tmpfs").arg(&gem);
    for ro in ["builtin", "installation_id"] {
        let p = gem.join(ro);
        bwrap.arg("--ro-bind-try").arg(&p).arg(&p);
    }
    for dir in STATE_DIRS {
        let p = gem.join(dir);
        if bind_state {
            let _ = fs::create_dir_all(&p);
            bwrap.arg("--bind").arg(&p).arg(&p);
        } else {
            bwrap.arg("--dir").arg(&p);
        }
    }
    for dir in PRIVATE_DIRS {
        bwrap.arg("--dir").arg(gem.join(dir));
    }
    bwrap
        .args(["--perms", "0400", "--ro-bind-data", &tok_num])
        .arg(gem.join("antigravity-oauth-token"));
    bwrap
        .args(["--perms", "0600", "--ro-bind-data", &set_num])
        .arg(gem.join("settings.json"));

    for (path, kind) in agent_masks(home, cwd) {
        match kind {
            MaskKind::EmptyMcp => {
                let fd = data_fd(br#"{"mcpServers":{}}"#)?;
                let num = fd.as_raw_fd().to_string();
                kept_fds.push(fd);
                bwrap
                    .args(["--perms", "0400", "--ro-bind-data", &num])
                    .arg(path);
            }
            MaskKind::EmptyHooks => {
                let fd = data_fd(br#"{"hooks":{}}"#)?;
                let num = fd.as_raw_fd().to_string();
                kept_fds.push(fd);
                bwrap
                    .args(["--perms", "0400", "--ro-bind-data", &num])
                    .arg(path);
            }
            MaskKind::Tmpfs => {
                bwrap.arg("--tmpfs").arg(path);
            }
        }
    }

    bwrap.arg("--").args(command);
    // Leak OwnedFd handles across exec (kernel closes them on child exit); bwrap closes after reading.
    for fd in kept_fds {
        let _ = fd.into_raw_fd();
    }
    let error = bwrap.exec();
    Err(error)
}

fn expiry(home: &Path) -> io::Result<()> {
    let raw = read_token_bytes(home)?;
    let secs = parse_token_expiry(&raw)?;
    println!("{secs}");
    Ok(())
}

/// Extract `token.expiry` (RFC3339) as unix epoch seconds without exposing any secret field.
pub(crate) fn parse_token_expiry(raw: &[u8]) -> io::Result<u64> {
    let value: Value = serde_json::from_slice(raw)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid token json"))?;
    let text = value["token"]["expiry"]
        .as_str()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "missing expiry"))?;
    parse_rfc3339_utc(text)
}

/// Minimal pure-Rust parser for RFC3339 UTC timestamps (`YYYY-MM-DDTHH:MM:SS[.frac]Z`).
pub(crate) fn parse_rfc3339_utc(input: &str) -> io::Result<u64> {
    let invalid = || io::Error::new(io::ErrorKind::InvalidData, "invalid rfc3339 timestamp");
    let body = input.strip_suffix('Z').ok_or_else(invalid)?;
    let (date, time) = body.split_once('T').ok_or_else(invalid)?;
    let time = time.split('.').next().unwrap_or(time);
    let mut d = date.split('-');
    let year: i64 = d
        .next()
        .ok_or_else(invalid)?
        .parse()
        .map_err(|_| invalid())?;
    let month: u32 = d
        .next()
        .ok_or_else(invalid)?
        .parse()
        .map_err(|_| invalid())?;
    let day: u32 = d
        .next()
        .ok_or_else(invalid)?
        .parse()
        .map_err(|_| invalid())?;
    if d.next().is_some() || !(1..=12).contains(&month) || !(1..=31).contains(&day) {
        return Err(invalid());
    }
    let mut t = time.split(':');
    let hour: u64 = t
        .next()
        .ok_or_else(invalid)?
        .parse()
        .map_err(|_| invalid())?;
    let min: u64 = t
        .next()
        .ok_or_else(invalid)?
        .parse()
        .map_err(|_| invalid())?;
    let sec: u64 = t
        .next()
        .ok_or_else(invalid)?
        .parse()
        .map_err(|_| invalid())?;
    if t.next().is_some() || hour > 23 || min > 59 || sec > 60 {
        return Err(invalid());
    }
    // Howard Hinnant's civil-from-days inverse algorithm.
    let y = year - i64::from(month <= 2);
    let era = y.div_euclid(400);
    let yoe = (y - era * 400) as u64;
    let m = u64::from(month);
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + u64::from(day) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe as i64 - 719_468;
    if days < 0 {
        return Err(invalid());
    }
    Ok(days as u64 * 86_400 + hour * 3600 + min * 60 + sec)
}

/// Run `agy usage --json` against a private token copy in `bwrap` and compare-and-swap
/// the refreshed token back onto the host file only if the host token did not change.
fn refresh(home: &Path, binary: &Path) -> io::Result<()> {
    let gem = home.join(".gemini/antigravity-cli");
    let cfg_dir = home.join(".gemini/config");
    let host_token = gem.join("antigravity-oauth-token");
    let before = read_token_bytes(home)?;
    let before_expiry = parse_token_expiry(&before)?;

    let mut random = [0_u8; 8];
    getrandom::fill(&mut random).map_err(|_| io::Error::other("entropy unavailable"))?;
    let tmp = std::env::temp_dir().join(format!("agy-refresh-{:016x}", u64::from_ne_bytes(random)));
    fs::create_dir(&tmp)?;
    fs::set_permissions(&tmp, fs::Permissions::from_mode(0o700))?;
    let result = (|| -> io::Result<()> {
        let priv_token = tmp.join("token");
        write_private(&priv_token, &before)?;
        let cfg_fd = data_fd(br#"{"plugins":{"swarm":{"enabled":false}},"userSettings":{}}"#)?;
        let set_fd = data_fd(
            br#"{"sharedServer":"off","modelProvider":"","trustedWorkspaces":[],"permissions":{"deny":["mcp(*)"]}}"#,
        )?;
        let cfg_num = cfg_fd.as_raw_fd().to_string();
        let set_num = set_fd.as_raw_fd().to_string();

        let status = Command::new("/usr/bin/bwrap")
            .args(["--die-with-parent", "--dev-bind", "/", "/"])
            .args(["--unshare-pid", "--proc", "/proc"])
            .args(["--tmpfs", "/run"])
            .args([
                "--ro-bind-try",
                "/run/systemd/resolve",
                "/run/systemd/resolve",
            ])
            .args(["--remount-ro", "/run"])
            .arg("--tmpfs")
            .arg(&cfg_dir)
            .args(["--perms", "0600", "--ro-bind-data", &cfg_num])
            .arg(cfg_dir.join("config.json"))
            .arg("--tmpfs")
            .arg(&gem)
            .args(
                PRIVATE_DIRS
                    .iter()
                    .flat_map(|d| [String::from("--dir"), gem.join(d).display().to_string()]),
            )
            .arg("--bind")
            .arg(&priv_token)
            .arg(gem.join("antigravity-oauth-token"))
            .args(["--perms", "0600", "--ro-bind-data", &set_num])
            .arg(gem.join("settings.json"))
            .arg("--")
            .arg(binary)
            .args(["usage", "--json"])
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()?;
        if !status.success() {
            return Err(io::Error::other("refresh failed"));
        }
        let after = fs::read(&priv_token)?;
        let after_expiry = parse_token_expiry(&after)?;
        if after_expiry <= before_expiry {
            return Ok(());
        }
        // Compare-and-swap: never overwrite a concurrent refresh by remote-control serve.
        let current = read_token_bytes(home)?;
        if current != before {
            return Ok(());
        }
        let temp_host = gem.join(format!(
            ".antigravity-oauth-token.bridge-{:016x}",
            u64::from_ne_bytes(random)
        ));
        write_private(&temp_host, &after)?;
        fs::rename(&temp_host, &host_token)?;
        let _ = File::open(&gem)?.sync_all();
        Ok(())
    })();
    let _ = fs::remove_dir_all(&tmp);
    result
}

fn write_private(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)?;
    file.write_all(bytes)?;
    file.sync_all()
}

/// Parse `/proc/locks` into the set of `(dev_major, dev_minor, inode)` currently locked.
pub(crate) fn parse_proc_locks(text: &str) -> HashSet<(u64, u64, u64)> {
    let mut out = HashSet::new();
    for line in text.lines() {
        // Format: "1: POSIX  ADVISORY  READ  250627 08:12:8028 0 EOF"
        let Some(dev_ino) = line.split_whitespace().nth(5) else {
            continue;
        };
        let mut parts = dev_ino.split(':');
        let (Some(maj), Some(min), Some(ino)) = (parts.next(), parts.next(), parts.next()) else {
            continue;
        };
        if let (Ok(maj), Ok(min), Ok(ino)) = (
            u64::from_str_radix(maj, 16),
            u64::from_str_radix(min, 16),
            ino.parse::<u64>(),
        ) {
            out.insert((maj, min, ino));
        }
    }
    out
}

fn inode_key(path: &Path) -> Option<(u64, u64, u64)> {
    let file = OpenOptions::new()
        .read(true)
        .custom_flags((OFlags::NOFOLLOW | OFlags::NONBLOCK).bits() as i32)
        .open(path)
        .ok()?;
    let meta = file.metadata().ok()?;
    if !meta.is_file() || meta.uid() != rustix::process::geteuid().as_raw() {
        return None;
    }
    let dev = meta.dev();
    let major = rustix::fs::major(dev) as u64;
    let minor = rustix::fs::minor(dev) as u64;
    Some((major, minor, meta.ino()))
}

fn parse_annotation(path: &Path) -> (Option<String>, bool) {
    let Ok(file) = control::open(path) else {
        return (None, false);
    };
    let mut text = String::new();
    if file
        .take(MAX_ANNOTATION_BYTES)
        .read_to_string(&mut text)
        .is_err()
    {
        return (None, false);
    }
    let archived = text.contains("archived:true") || text.contains("archived: true");
    let title = text
        .split_once("title:\"")
        .and_then(|(_, rest)| rest.split_once('"'))
        .map(|(t, _)| t.to_owned())
        .filter(|t| !t.trim().is_empty());
    (title, archived)
}

fn inspect(home: &Path) -> io::Result<()> {
    let gem = home.join(".gemini/antigravity-cli");
    let locks_text = fs::read_to_string("/proc/locks")?;
    let locked_inodes = parse_proc_locks(&locks_text);
    let mut locked = BTreeSet::new();

    for (dir_name, suffixes) in [
        ("conversations", &["db", "db-shm"][..]),
        ("presence", &["lock"][..]),
    ] {
        let Ok(entries) = fs::read_dir(gem.join(dir_name)) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
                continue;
            };
            let Some(id) = suffixes
                .iter()
                .find_map(|s| name.strip_suffix(&format!(".{s}")))
                .filter(|id| crate::live_check::uuid_shape(id))
            else {
                continue;
            };
            if inode_key(&path).is_some_and(|key| locked_inodes.contains(&key)) {
                locked.insert(id.to_owned());
            }
        }
    }

    let mut sessions = Vec::new();
    let mut busy = BTreeSet::new();
    let db_path = gem.join("conversation_summaries.db");
    if db_path.is_file() {
        let conn = Connection::open_with_flags(
            &db_path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
        .map_err(|e| io::Error::other(format!("open summaries db: {e}")))?;

        let mut archived_fts: HashMap<String, bool> = HashMap::new();
        if let Ok(mut stmt) = conn.prepare(
            "SELECT conversation_id, MAX(archived) FROM conversations_fts GROUP BY conversation_id",
        ) && let Ok(rows) = stmt.query_map([], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)? != 0))
        }) {
            for row in rows.flatten() {
                archived_fts.insert(row.0, row.1);
            }
        }

        let mut parents: BTreeMap<String, Vec<String>> = BTreeMap::new();
        if let Ok(mut stmt) =
            conn.prepare("SELECT conversation_id, parent_id FROM conversation_parents")
            && let Ok(rows) =
                stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))
        {
            for (child, parent) in rows.flatten() {
                parents.entry(child).or_default().push(parent);
            }
        }

        let mut active_raw = HashSet::new();
        let mut stmt = conn
            .prepare(
                "SELECT conversation_id, title, last_modified_time, workspace_uris, status,
                        non_top_level, parent_conversation_id, spawner_conversation_id,
                        not_fully_idle, killed, has_waiting_steps
                 FROM conversation_summaries",
            )
            .map_err(|e| io::Error::other(format!("query summaries: {e}")))?;
        let rows = stmt
            .query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, String>(4)?,
                    r.get::<_, i64>(5)? != 0,
                    r.get::<_, String>(6)?,
                    r.get::<_, String>(7)?,
                    r.get::<_, i64>(8)? != 0,
                    r.get::<_, i64>(9)? != 0,
                    r.get::<_, i64>(10)? != 0,
                ))
            })
            .map_err(|e| io::Error::other(format!("iterate summaries: {e}")))?;

        for row in rows {
            let (
                id,
                db_title,
                updated,
                workspace_uris,
                status,
                non_top_level,
                parent_id,
                spawner_id,
                not_fully_idle,
                killed,
                has_waiting_steps,
            ) = row.map_err(|e| io::Error::other(format!("read summary row: {e}")))?;
            if !parent_id.is_empty() {
                parents
                    .entry(id.clone())
                    .or_default()
                    .push(parent_id.clone());
            }
            if !spawner_id.is_empty() {
                parents
                    .entry(id.clone())
                    .or_default()
                    .push(spawner_id.clone());
            }
            let active = !killed
                && (matches!(
                    status.as_str(),
                    "CASCADE_RUN_STATUS_RUNNING"
                        | "CASCADE_RUN_STATUS_BUSY"
                        | "CASCADE_RUN_STATUS_CANCELING"
                ) || not_fully_idle
                    || has_waiting_steps);
            if active {
                active_raw.insert(id.clone());
            }
            if non_top_level || !parent_id.is_empty() || !crate::live_check::uuid_shape(&id) {
                continue;
            }
            let (ann_title, ann_archived) =
                parse_annotation(&gem.join("annotations").join(format!("{id}.pbtxt")));
            let title = ann_title
                .or_else(|| (!db_title.trim().is_empty()).then_some(db_title))
                .unwrap_or_else(|| "Untitled".into());
            let archived = ann_archived || archived_fts.get(&id).copied().unwrap_or(false);
            let cwd = single_workspace_path(&workspace_uris);
            let db_ok = gem
                .join("conversations")
                .join(format!("{id}.db"))
                .symlink_metadata()
                .is_ok_and(|m| m.is_file() && m.uid() == rustix::process::geteuid().as_raw());
            sessions.push(json!({
                "id": id,
                "title": title,
                "updated": updated,
                "cwd": cwd,
                "archived": archived,
                "db_ok": db_ok,
            }));
        }

        // Propagate any active child/swarm session upward to its parent/spawner.
        for id in active_raw {
            let mut stack = vec![id];
            let mut visited = HashSet::new();
            while let Some(cur) = stack.pop() {
                if !visited.insert(cur.clone()) {
                    continue;
                }
                busy.insert(cur.clone());
                if let Some(ps) = parents.get(&cur) {
                    stack.extend(ps.iter().cloned());
                }
            }
        }
    }

    let out = json!({
        "sessions": sessions,
        "busy": busy.into_iter().collect::<Vec<_>>(),
        "locked": locked.into_iter().collect::<Vec<_>>(),
    });
    println!("{out}");
    Ok(())
}

fn single_workspace_path(raw: &str) -> Option<String> {
    let arr: Vec<String> = serde_json::from_str(raw).ok()?;
    if arr.len() != 1 {
        return None;
    }
    let uri = arr[0].strip_prefix("file://")?;
    Some(percent_decode(uri))
}

fn percent_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(h), Some(l)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2]))
        {
            out.push((h << 4) | l);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strip_refresh_token_keeps_access_token_and_drops_refresh() {
        let raw = br#"{"token":{"access_token":"abc","token_type":"Bearer","refresh_token":"secret","expiry":"2026-12-27T14:00:00Z"},"auth_method":"consumer"}"#;
        let stripped = strip_refresh_token(raw).unwrap();
        let text = String::from_utf8(stripped).unwrap();
        assert!(!text.contains("refresh_token"));
        assert!(!text.contains("secret"));
        assert!(text.contains("access_token"));
        assert!(strip_refresh_token(br#"{"token":{}}"#).is_err());
    }

    #[test]
    fn parses_rfc3339_expiry() {
        assert_eq!(parse_rfc3339_utc("1970-01-01T00:00:00Z").unwrap(), 0);
        assert_eq!(
            parse_rfc3339_utc("2026-12-27T14:11:38.745051817Z").unwrap(),
            1_798_380_698
        );
        assert!(parse_rfc3339_utc("not-a-time").is_err());
    }

    #[test]
    fn parses_proc_locks_hex_dev_and_inode() {
        let sample = "\
1: FLOCK  ADVISORY  WRITE 250627 08:12:8028 0 EOF
2: POSIX  ADVISORY  READ  321781 08:12:12345 1073741826 1073742335
";
        let set = parse_proc_locks(sample);
        assert!(set.contains(&(0x08, 0x12, 8028)));
        assert!(set.contains(&(0x08, 0x12, 12345)));
    }

    #[test]
    fn masks_ancestor_agent_configs() {
        let mut random = [0_u8; 8];
        getrandom::fill(&mut random).unwrap();
        let root = std::env::temp_dir().join(format!("agy-mask-{:x}", u64::from_ne_bytes(random)));
        let sub = root.join("repo/sub");
        fs::create_dir_all(&sub).unwrap();
        fs::create_dir_all(root.join("repo/.agents/plugins")).unwrap();
        fs::write(root.join("repo/.agents/mcp_config.json"), "{}").unwrap();
        fs::write(root.join("repo/.agents/hooks.json"), "{}").unwrap();
        let masks = agent_masks(&root, &sub);
        assert!(masks.contains(&(
            root.join("repo/.agents/mcp_config.json"),
            MaskKind::EmptyMcp
        )));
        assert!(masks.contains(&(root.join("repo/.agents/hooks.json"), MaskKind::EmptyHooks)));
        assert!(masks.contains(&(root.join("repo/.agents/plugins"), MaskKind::Tmpfs)));
        let _ = fs::remove_dir_all(&root);
    }
}
