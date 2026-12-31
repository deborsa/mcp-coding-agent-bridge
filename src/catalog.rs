use crate::{
    codex::Client,
    gateway::{Permissions, Search, Threads},
};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashSet},
    path::Path,
};
pub type Result<T> = std::result::Result<T, &'static str>;
pub(crate) static ROOTS: std::sync::OnceLock<(String, String)> = std::sync::OnceLock::new();
pub fn projects_root() -> &'static str {
    ROOTS.get().map_or("/srv/workspaces/projects", |r| &r.0)
}
pub fn solo() -> &'static str {
    ROOTS.get().map_or("/srv/workspaces/standalone", |r| &r.1)
}
pub fn visible(p: &Path) -> bool {
    (p.starts_with(projects_root()) || p.starts_with(solo()))
        && p.canonicalize().is_ok_and(|c| c == p && c.is_dir())
}
pub fn valid_name(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 100
        && !s.starts_with('.')
        && s.trim() == s
        && s.chars().all(|c| c.is_alphanumeric() || " -_.".contains(c))
}
pub fn safe(path: &str) -> bool {
    let p = Path::new(path);
    p.starts_with(projects_root())
        && !p.starts_with(solo())
        && p.canonicalize().is_ok_and(|c| c == p && c.is_dir())
}
pub fn make_dir(path: &str) -> Result<()> {
    let p = Path::new(path);
    if safe(path) {
        return Ok(());
    }
    let parent = p.parent().ok_or("project_not_allowed")?;
    if !(parent == Path::new(projects_root()) || parent == Path::new(solo()))
        || !parent.canonicalize().is_ok_and(|v| v == parent)
    {
        return Err("project_not_allowed");
    }
    if !p.exists() {
        std::fs::create_dir(p).map_err(|_| "directory_creation_failed")?;
    }
    if p.canonicalize().is_ok_and(|v| v == p && v.is_dir()) {
        Ok(())
    } else {
        Err("project_not_allowed")
    }
}
pub async fn rpc(c: &Client, m: &'static str, p: Value) -> Result<Value> {
    c.call(m, p).await.map_err(|e| match e {
        crate::codex::Error::Rpc(-32601) => "method_unsupported",
        crate::codex::Error::Rpc(_) => "codex_rejected",
        _ => "codex_unavailable",
    })
}
async fn pages(c: &Client, m: &'static str, mut p: Value) -> Result<Vec<Value>> {
    let mut all = vec![];
    let mut seen = HashSet::new();
    loop {
        let mut v = rpc(c, m, p.clone()).await?;
        if m == "thread/list" {
            for row in v["data"].as_array_mut().ok_or("invalid_catalog")? {
                row.as_object_mut()
                    .ok_or("invalid_catalog")?
                    .retain(|k, _| {
                        matches!(
                            k.as_str(),
                            "name"
                                | "id"
                                | "projectId"
                                | "status"
                                | "cwd"
                                | "parentThreadId"
                                | "attachedToThreadId"
                                | "ephemeral"
                                | "canAcceptDirectInput"
                        )
                    });
            }
        }
        all.extend(
            v["data"]
                .as_array()
                .ok_or("invalid_catalog")?
                .iter()
                .cloned(),
        );
        if v["nextCursor"].is_null() {
            return Ok(all);
        }
        if !seen.insert(v["nextCursor"].clone()) || all.len() > 20000 {
            return Err("incomplete_catalog");
        }
        p["cursor"] = v["nextCursor"].clone();
    }
}
pub async fn account(c: &Client, archived: bool) -> Result<Vec<Value>> {
    let mut data = pages(
        c,
        "thread/list",
        json!({"currentAccountOnly":true,"archived":archived,"limit":100,"sortKey":"updated_at"}),
    )
    .await?;
    data.retain(|v| {
        v["parentThreadId"].is_null()
            && v["attachedToThreadId"].is_null()
            && v["ephemeral"] != true
            && v["canAcceptDirectInput"] != false
            && v["cwd"].as_str().is_some_and(|p| visible(Path::new(p)))
    });
    Ok(data)
}
pub fn matches_query(s: &str, q: &Option<String>) -> bool {
    q.as_ref()
        .is_none_or(|v| s.to_lowercase().contains(&v.to_lowercase()))
}
pub fn page(
    key: &str,
    mut rows: Vec<Value>,
    cursor: Option<usize>,
    limit: Option<usize>,
) -> Result<Value> {
    let start = cursor.unwrap_or_default();
    let count = limit.unwrap_or(10);
    if start > rows.len() || !(1..=20).contains(&count) {
        return Err("invalid_page");
    }
    let end = (start + count).min(rows.len());
    let mut out = json!({});
    if end < rows.len() {
        out["cursor"] = json!(end)
    }
    out[key] = json!(rows.drain(start..end).collect::<Vec<_>>());
    Ok(out)
}
async fn native(c: &Client) -> Result<Vec<Value>> {
    pages(c, "project/list", json!({})).await
}
pub async fn threads(c: &Client, a: Threads) -> Result<Value> {
    let archived = a.archived.unwrap_or_default();
    let projects = native(c).await?;
    let mut rows = vec![];
    for v in account(c, archived).await? {
        let title = v["name"]
            .as_str()
            .filter(|s| !s.is_empty())
            .unwrap_or("Untitled");
        let cwd = v["cwd"].as_str().unwrap_or("");
        let project = projects
            .iter()
            .find(|p| p["id"] == v["projectId"])
            .and_then(|p| p["name"].as_str())
            .or_else(|| {
                if Path::new(cwd).starts_with(solo()) {
                    None
                } else {
                    Path::new(cwd).file_name()?.to_str()
                }
            });
        if !matches_query(title, &a.query)
            || a.project.as_deref().is_some_and(|n| Some(n) != project)
        {
            continue;
        }
        let status = if archived {
            "archived"
        } else {
            match v["status"]["type"].as_str() {
                Some("idle") => "idle",
                Some("active")
                    if v["status"]["activeFlags"]
                        .as_array()
                        .is_some_and(|s| s.iter().any(|f| f == "waitingOnApproval")) =>
                {
                    "waiting_approval"
                }
                Some("active") => "running",
                Some("notLoaded") => "unloaded",
                _ => "unknown",
            }
        };
        let mut row = json!({"id":v["id"],"title":title.chars().take(120).collect::<String>(),"status":status});
        if let Some(p) = project {
            row["project"] = json!(p)
        }
        rows.push(row)
    }
    let mut result = page("threads", rows, a.cursor, a.limit)?;
    if !archived {
        for row in result["threads"].as_array_mut().ok_or("invalid_catalog")? {
            if matches!(
                row["status"].as_str(),
                Some("running" | "idle" | "waiting_approval")
            ) && let Some(t) = row["id"].as_str()
                && let Ok(q) = rpc(c, "thread/queue/list", json!({"threadId":t,"limit":1})).await
                && let Some(items) = q["data"].as_array()
            {
                row["has_pending_queue"] = json!(!items.is_empty());
            }
        }
    }
    Ok(result)
}
pub async fn projects(c: &Client) -> Result<Vec<Value>> {
    let mut map = BTreeMap::new();
    for t in account(c, false).await? {
        if let Some(p) = t["cwd"].as_str().filter(|s| safe(s)) {
            map.insert(
                p.to_owned(),
                json!({"path":p,"name":Path::new(p).file_name().and_then(|v|v.to_str())}),
            );
        }
    }
    if let Ok(entries) = std::fs::read_dir(projects_root()) {
        for e in entries.flatten() {
            if let Some(p) = e.path().to_str().filter(|s| safe(s)) {
                map.insert(p.into(), json!({"path":p,"name":e.file_name().to_str()}));
            }
        }
    }
    let mut rows = vec![];
    for p in native(c).await? {
        for r in p["roots"].as_array().ok_or("invalid_project")? {
            if let Some(path) = r["path"].as_str() {
                map.remove(path);
                rows.push(json!({"name":p["name"],"path":path,"id":p["id"]}));
            }
        }
    }
    rows.extend(map.into_values());
    Ok(rows)
}
pub async fn search(c: &Client, a: Search) -> Result<Value> {
    let mut rows = projects(c).await?;
    rows.retain(|v| {
        matches_query(v["name"].as_str().unwrap_or(""), &a.query)
            && v["path"].as_str().is_some_and(safe)
    });
    page("projects", rows, a.cursor, a.limit)
}
pub async fn resolve(c: &Client, name: &str) -> Result<(String, Option<String>)> {
    let rows = projects(c).await?;
    let mut found = rows.iter().filter(|v| v["name"] == name);
    let first = found.next();
    if found.next().is_some() {
        return Err("ambiguous_project");
    }
    if let Some(v) = first {
        let p = v["path"]
            .as_str()
            .filter(|p| safe(p))
            .ok_or("project_not_allowed")?;
        Ok((p.into(), v["id"].as_str().map(String::from)))
    } else {
        Ok((format!("{}/{name}", projects_root()), None))
    }
}
pub async fn models(c: &Client) -> Result<Value> {
    let mut out = json!({});
    let mut models = vec![];
    for v in pages(c, "model/list", json!({})).await? {
        if v["hidden"] == true {
            continue;
        }
        if v["isDefault"] == true {
            out["default"] = v["model"].clone()
        }
        let efforts: Vec<_> = v["supportedReasoningEfforts"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|e| e["reasoningEffort"].as_str())
            .collect();
        models.push(
            json!({"id":v["model"],"default_effort":v["defaultReasoningEffort"],"efforts":efforts}),
        )
    }
    out["models"] = json!(models);
    Ok(out)
}
pub fn profile(s: &str) -> Result<Permissions> {
    match s {
        "readOnly" | "read-only" => Ok(Permissions::ReadOnly),
        "workspaceWrite" | "workspace-write" => Ok(Permissions::WorkspaceWrite),
        "dangerFullAccess" | "danger-full-access" => Ok(Permissions::FullAccess),
        _ => Err("permissions_required"),
    }
}
pub fn mode(p: Permissions) -> Result<&'static str> {
    match p {
        Permissions::FullAccess => Ok("danger-full-access"),
        Permissions::ReadOnly => Ok("read-only"),
        Permissions::WorkspaceWrite => Ok("workspace-write"),
        _ => Err("permissions_required"),
    }
}
pub fn policy(p: Permissions) -> Result<Value> {
    match p {
        Permissions::FullAccess => Ok(json!({"type":"dangerFullAccess"})),
        Permissions::ReadOnly => Ok(json!({"type":"readOnly","networkAccess":false})),
        Permissions::WorkspaceWrite => Ok(
            json!({"type":"workspaceWrite","networkAccess":false,"writableRoots":[],"excludeSlashTmp":true,"excludeTmpdirEnvVar":true}),
        ),
        _ => Err("permissions_required"),
    }
}
