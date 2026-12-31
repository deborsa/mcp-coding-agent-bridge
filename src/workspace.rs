use crate::gateway::Permissions;
use std::path::{Path, PathBuf};
/// Never a working directory of a turn, neither directly nor through a parent or child.
const PROTECTED: [&str; 7] = [
    ".claude", ".codex", ".config", ".gemini", ".ssh", ".local", ".cargo",
];
const PROTECTED_SYSTEM: [&str; 7] = [
    "/root",
    "/var/lib/agent-bridge",
    "/etc",
    "/opt",
    "/run",
    "/tmp",
    "/var/tmp",
];

/// Canonical working directory validation shared across unit-based agents.
pub(crate) fn path_allowed(
    home: &Path,
    hidden: &[PathBuf],
    workspace_roots: &[PathBuf],
    path: &Path,
    profile: Option<Permissions>,
) -> Result<PathBuf, &'static str> {
    let real = path.canonicalize().map_err(|_| "unknown_cwd")?;
    if !real.is_dir() {
        return Err("unknown_cwd");
    }
    let related = |other: &Path| real.starts_with(other) || other.starts_with(&real);
    if home.starts_with(&real)
        || PROTECTED.iter().any(|p| related(&home.join(p)))
        || PROTECTED_SYSTEM.iter().any(|p| related(Path::new(p)))
        || hidden.iter().any(|p| related(p))
    {
        return Err("project_not_allowed");
    }
    let writable =
        crate::catalog::visible(&real) || workspace_roots.iter().any(|root| real.starts_with(root));
    if crate::catalog::ROOTS.get().is_some() && (!writable || real != path) {
        return Err("project_not_allowed");
    }
    if profile == Some(Permissions::WorkspaceWrite) && !writable {
        return Err("workspace_write_not_allowed_here");
    }
    Ok(real)
}
