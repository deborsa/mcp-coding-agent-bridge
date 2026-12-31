//! Find local Claude sessions. The transcript format is internal to Claude Code, so
//! everything read from it is optional and a doubtful session is not continued.
use super::control;
use serde::Deserialize;
use std::{
    collections::{BTreeSet, HashMap},
    fs,
    io::{self, Read, Seek, SeekFrom},
    path::{Path, PathBuf},
    time::SystemTime,
};

/// Read from the start and from the end of a transcript.
const PART: u64 = 64 * 1024;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Session {
    pub id: String,
    pub title: Option<String>,
    /// Only set when it is certain. Without it the session cannot be continued.
    pub cwd: Option<PathBuf>,
    pub updated: SystemTime,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Entry {
    session_id: Option<String>,
    cwd: Option<String>,
    custom_title: Option<String>,
    ai_title: Option<String>,
}

/// Claude names the directory of a project after its path.
pub fn encode(cwd: &str) -> String {
    cwd.replace(|c: char| !c.is_ascii_alphanumeric(), "-")
}

fn read(path: &Path, id: &str) -> io::Result<Session> {
    let mut file = control::open(path)?;
    let meta = file.metadata()?;
    let mut text = Vec::new();
    if meta.len() <= 2 * PART {
        (&mut file).take(2 * PART).read_to_end(&mut text)?;
    } else {
        (&mut file).take(PART).read_to_end(&mut text)?;
        text.push(b'\n');
        file.seek(SeekFrom::End(-(PART as i64)))?;
        (&mut file).take(PART).read_to_end(&mut text)?;
    }
    let (mut custom, mut generated) = (None, None);
    let mut cwds = BTreeSet::new();
    let mut foreign = false;
    let named = |title: &String| !title.trim().is_empty();
    // Cut lines at the seams are no valid JSON and drop out here.
    for entry in text
        .split(|b| *b == b'\n')
        .filter_map(|line| serde_json::from_slice::<Entry>(line).ok())
    {
        foreign |= entry.session_id.is_some_and(|other| other != id);
        custom = entry.custom_title.filter(named).or(custom);
        generated = entry.ai_title.filter(named).or(generated);
        cwds.extend(entry.cwd);
    }
    // A session may change its directory. The project directory names the original one.
    let project = path
        .parent()
        .and_then(Path::file_name)
        .and_then(|n| n.to_str());
    let mut matching = cwds
        .into_iter()
        .filter(|cwd| cwd.starts_with('/') && Some(encode(cwd).as_str()) == project);
    let cwd = match (matching.next(), matching.next()) {
        (Some(cwd), None) if !foreign => Some(cwd.into()),
        _ => None,
    };
    Ok(Session {
        id: id.into(),
        title: custom.or(generated),
        cwd,
        updated: meta.modified()?,
    })
}

fn directories(projects: &Path) -> io::Result<Vec<PathBuf>> {
    match fs::read_dir(projects) {
        Ok(entries) => Ok(entries.flatten().map(|e| e.path()).collect()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(Vec::new()),
        Err(error) => Err(error),
    }
}

/// All sessions, the most recent first.
pub fn list(projects: &Path) -> io::Result<Vec<Session>> {
    let mut found: HashMap<String, Session> = HashMap::new();
    for directory in directories(projects)? {
        let Ok(files) = fs::read_dir(directory) else {
            continue;
        };
        for path in files.flatten().map(|f| f.path()) {
            let Some(id) = path
                .file_name()
                .and_then(|n| n.to_str())
                .and_then(|n| n.strip_suffix(".jsonl"))
                .filter(|id| crate::live_check::uuid_shape(id))
            else {
                continue;
            };
            let Ok(session) = read(&path, id) else {
                continue;
            };
            found
                .entry(id.into())
                .and_modify(|known| {
                    known.cwd = None;
                    known.updated = known.updated.max(session.updated);
                })
                .or_insert(session);
        }
    }
    let mut list: Vec<_> = found.into_values().collect();
    list.sort_by(|a, b| b.updated.cmp(&a.updated).then_with(|| a.id.cmp(&b.id)));
    Ok(list)
}

pub fn find(projects: &Path, id: &str) -> io::Result<Option<Session>> {
    let mut found = None;
    for directory in directories(projects)? {
        let path = directory.join(format!("{id}.jsonl"));
        if fs::symlink_metadata(&path).is_err() {
            continue;
        }
        let session = read(&path, id)?;
        if found.replace(session).is_some() {
            return Err(io::Error::other("duplicate session"));
        }
    }
    Ok(found)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const ID: &str = "11111111-2222-4333-8444-555555555555";

    struct Projects(PathBuf);
    impl Projects {
        fn new() -> Self {
            let mut random = [0_u8; 8];
            getrandom::fill(&mut random).unwrap();
            let path =
                std::env::temp_dir().join(format!("sessions-{:x}", u64::from_ne_bytes(random)));
            fs::create_dir(&path).unwrap();
            Self(path)
        }
        fn add(&self, directory: &str, id: &str, lines: &[serde_json::Value]) {
            let directory = self.0.join(directory);
            fs::create_dir_all(&directory).unwrap();
            let text: String = lines.iter().map(|l| format!("{l}\n")).collect();
            fs::write(directory.join(format!("{id}.jsonl")), text).unwrap();
        }
    }
    impl Drop for Projects {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn titles_and_directories_come_from_both_ends() {
        let p = Projects::new();
        let filler = json!({"type":"x","sessionId":ID,"text":"y".repeat(300_000)});
        p.add(
            "-work-a-b",
            ID,
            &[
                json!({"type":"user","sessionId":ID,"cwd":"/work/a-b"}),
                json!({"type":"custom-title","sessionId":ID,"customTitle":"old"}),
                filler,
                json!({"type":"user","sessionId":ID,"cwd":"/work/a-b/sub"}),
                json!({"type":"custom-title","sessionId":ID,"customTitle":"new"}),
                json!({"type":"ai-title","sessionId":ID,"aiTitle":"generated"}),
            ],
        );
        let s = find(&p.0, ID).unwrap().unwrap();
        assert_eq!(s.title.as_deref(), Some("new"));
        assert_eq!(s.cwd.as_deref(), Some(Path::new("/work/a-b")));
        assert_eq!(list(&p.0).unwrap(), [s]);
        assert_eq!(find(&p.0, &ID.replace('1', "9")).unwrap(), None);
    }

    #[test]
    fn doubtful_sessions_are_listed_without_a_directory() {
        let user = |cwd: &str| json!({"type":"user","sessionId":ID,"cwd":cwd});
        for lines in [
            vec![],
            vec![json!("damaged")],
            vec![user("/elsewhere")],
            // Both paths have the same encoding.
            vec![user("/work/a-b"), user("/work/a/b")],
            vec![
                user("/work/a-b"),
                json!({"sessionId":"other","cwd":"/work/a-b"}),
            ],
        ] {
            let p = Projects::new();
            p.add("-work-a-b", ID, &lines);
            let found = list(&p.0).unwrap();
            assert_eq!(found.len(), 1);
            assert_eq!(found[0].cwd, None, "{lines:?}");
        }
        let p = Projects::new();
        p.add("-work-a-b", ID, &[user("/work/a-b")]);
        p.add("-work-c", ID, &[user("/work/c")]);
        assert_eq!(list(&p.0).unwrap()[0].cwd, None);
        assert!(find(&p.0, ID).is_err());
    }

    #[test]
    fn links_and_other_files_are_ignored() {
        let p = Projects::new();
        p.add("-work", "notes", &[]);
        std::os::unix::fs::symlink(
            "/etc/hostname",
            p.0.join("-work").join(format!("{ID}.jsonl")),
        )
        .unwrap();
        assert!(list(&p.0).unwrap().is_empty());
        assert!(find(&p.0, ID).is_err());
    }
}
