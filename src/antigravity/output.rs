//! Bounded reader for the `stream-json` NDJSON output of one Antigravity turn.
//!
//! Records are parsed directly from the file. Large tool inputs and outputs are skipped
//! with `IgnoredAny` so memory stays bounded regardless of record size.
use crate::progress::Step;
use serde::{Deserialize, de::IgnoredAny};
use std::{
    collections::BTreeSet,
    fs::File,
    io::{self, BufRead, BufReader, Read, Seek, SeekFrom},
};

pub const FILE_LIMIT: u64 = 256 * 1024 * 1024;
pub const ANSWER_LIMIT: usize = 4 * 1024 * 1024;
/// Encoded size up to which a terminal record may be loaded.
const RECORD_LIMIT: u64 = 32 * 1024 * 1024;
/// Encoded size up to which a `step_update` is parsed for progress text or error details.
const PROGRESS_LIMIT: u64 = 1024 * 1024;

#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct Init {
    pub conversation_id: String,
    pub cwd: String,
    pub model: String,
    pub permission_mode: String,
    pub tools: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Terminal {
    Answer(String),
    TooLarge,
    Interrupted,
    Failed,
}

#[derive(Debug, Default)]
pub struct Summary {
    pub init: Option<Init>,
    pub terminal: Option<Terminal>,
    /// Input that did not come from this single request.
    pub mixed: bool,
    /// The stream is malformed or contradictory. Nothing in it may be trusted.
    pub broken: Option<&'static str>,
    pub error: Option<&'static str>,
}

impl Summary {
    fn fail(&mut self, cause: &'static str) {
        self.broken.get_or_insert(cause);
    }
}

/// Constant-memory first pass over any NDJSON record.
#[derive(Deserialize)]
struct Head {
    event: String,
    #[serde(default)]
    conversation_id: Option<String>,
    #[serde(default)]
    init: Option<IgnoredAny>,
    #[serde(default)]
    step_update: Option<StepHead>,
    #[serde(default)]
    result: Option<ResultHead>,
}

#[derive(Deserialize)]
struct StepHead {
    #[serde(default)]
    conversation_id: Option<String>,
    #[serde(default)]
    step_index: Option<u64>,
    #[serde(default)]
    state: Option<String>,
    #[serde(default)]
    step_type: Option<String>,
    #[serde(default)]
    tool_name: Option<String>,
    #[serde(default)]
    tool_info: Option<IgnoredAny>,
    #[serde(default)]
    subagent_info: Option<IgnoredAny>,
    #[serde(default)]
    usage: Option<IgnoredAny>,
}

#[derive(Deserialize)]
struct ResultHead {
    #[serde(default)]
    conversation_id: Option<String>,
    #[serde(default)]
    status: Option<String>,
    #[serde(default)]
    num_turns: Option<u64>,
    #[serde(default)]
    response: Option<IgnoredAny>,
    #[serde(default)]
    error: Option<IgnoredAny>,
    #[serde(default)]
    usage: Option<IgnoredAny>,
}

#[derive(Deserialize)]
struct InitEnvelope {
    #[serde(default)]
    conversation_id: String,
    init: InitBody,
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct InitBody {
    cwd: String,
    model: String,
    permission_mode: String,
    tools: Vec<String>,
}

#[derive(Deserialize)]
struct StepEnvelope {
    step_update: StepBody,
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct StepBody {
    step_type: String,
    state: String,
    text_delta: Option<String>,
    tool_info: Option<ToolInfoBody>,
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct ToolInfoBody {
    error: Option<ToolErrorBody>,
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct ToolErrorBody {
    message: Option<String>,
}

#[derive(Deserialize)]
struct ResultEnvelope {
    result: ResultBody,
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct ResultBody {
    status: String,
    response: Option<String>,
    error: Option<String>,
}

pub struct Scanner {
    file: BufReader<File>,
    offset: u64,
    /// `None` only for an unbound new thread until its first `init` fixes the UUID.
    expected_session: Option<String>,
    /// True for bridge-created new threads (remains true after bind and restart).
    created_by_bridge: bool,
    user_input_steps: BTreeSet<u64>,
    seen_tool_steps: BTreeSet<u64>,
    pub summary: Summary,
}

impl Scanner {
    pub fn new(file: File, expected_session: Option<String>, created_by_bridge: bool) -> Self {
        Self {
            file: BufReader::new(file),
            offset: 0,
            expected_session,
            created_by_bridge,
            user_input_steps: BTreeSet::new(),
            seen_tool_steps: BTreeSet::new(),
            summary: Summary::default(),
        }
    }

    pub fn advance(&mut self, end: bool) -> io::Result<Vec<Step>> {
        let mut steps = Vec::new();
        self.file.seek(SeekFrom::Start(self.offset))?;
        while self.offset < FILE_LIMIT {
            let (length, complete) = line_length(&mut self.file)?;
            if !complete {
                if end && length > 0 {
                    self.summary.fail("partial_record");
                }
                break;
            }
            if self.record(length, &mut steps).is_err() {
                self.summary.fail("invalid_record");
            }
            self.offset += length + 1;
            self.file.seek(SeekFrom::Start(self.offset))?;
        }
        Ok(steps)
    }

    fn parse<T: serde::de::DeserializeOwned>(&mut self, length: u64) -> io::Result<T> {
        self.file.seek(SeekFrom::Start(self.offset))?;
        Ok(serde_json::from_reader((&mut self.file).take(length))?)
    }

    fn check_session(&mut self, id: Option<&str>) -> bool {
        let Some(id) = id else {
            return true;
        };
        match &self.expected_session {
            Some(expected) if expected != id => {
                self.summary.fail("other_session");
                false
            }
            None => {
                self.summary.fail("missing_init");
                false
            }
            Some(_) => true,
        }
    }

    fn record(&mut self, length: u64, steps: &mut Vec<Step>) -> io::Result<()> {
        let head: Head = self.parse(length)?;
        if self.summary.terminal.is_some() {
            self.summary.fail("record_after_result");
            return Ok(());
        }
        match head.event.as_str() {
            "init" => {
                if head.init.is_none() || length > PROGRESS_LIMIT {
                    self.summary.fail("invalid_init");
                    return Ok(());
                }
                let env: InitEnvelope = self.parse(length)?;
                if !crate::live_check::uuid_shape(&env.conversation_id)
                    || env.conversation_id.bytes().any(|b| b.is_ascii_uppercase())
                {
                    self.summary.fail("invalid_session_id");
                    return Ok(());
                }
                match &self.expected_session {
                    Some(expected) if expected != &env.conversation_id => {
                        self.summary.fail("other_session");
                        return Ok(());
                    }
                    None => self.expected_session = Some(env.conversation_id.clone()),
                    Some(_) => {}
                }
                let init = Init {
                    conversation_id: env.conversation_id,
                    cwd: env.init.cwd,
                    model: env.init.model,
                    permission_mode: env.init.permission_mode,
                    tools: env.init.tools,
                };
                if self.summary.init.replace(init).is_some() {
                    self.summary.fail("second_init");
                }
            }
            "step_update" => {
                if self.summary.init.is_none() {
                    self.summary.fail("missing_init");
                    return Ok(());
                }
                let Some(step) = head.step_update else {
                    self.summary.fail("invalid_record");
                    return Ok(());
                };
                let _ = (step.tool_info, step.subagent_info, step.usage);
                if !self.check_session(
                    step.conversation_id
                        .as_deref()
                        .or(head.conversation_id.as_deref()),
                ) {
                    return Ok(());
                }
                match step.step_type.as_deref() {
                    Some("user_input") => {
                        let idx = step.step_index.unwrap_or(u64::MAX);
                        self.user_input_steps.insert(idx);
                        if self.user_input_steps.len() > 1 {
                            self.summary.mixed = true;
                        }
                    }
                    Some("tool") => {
                        let idx = step.step_index.unwrap_or(u64::MAX);
                        if self.seen_tool_steps.insert(idx)
                            && let Some(name) = step.tool_name.as_deref()
                        {
                            steps.push(Step::Activity(tool_label(name)));
                        }
                        if step.state.as_deref() == Some("ERROR")
                            && length <= PROGRESS_LIMIT
                            && let Ok(env) = self.parse::<StepEnvelope>(length)
                            && env
                                .step_update
                                .tool_info
                                .and_then(|info| info.error)
                                .and_then(|err| err.message)
                                .is_some_and(|msg| msg.contains("Permission denied"))
                        {
                            steps.push(Step::Activity("permission_denied"));
                        }
                    }
                    Some("agent_response") => {
                        if length <= PROGRESS_LIMIT
                            && let Ok(env) = self.parse::<StepEnvelope>(length)
                            && let Some(delta) =
                                env.step_update.text_delta.filter(|text| !text.is_empty())
                        {
                            steps.push(Step::Text(delta));
                        }
                    }
                    Some("system_message") | Some("checkpoint") => {}
                    Some("thinking") | Some("reasoning") => {
                        let idx = step.step_index.unwrap_or(u64::MAX);
                        if self.seen_tool_steps.insert(idx) {
                            steps.push(Step::Activity("reasoning"));
                        }
                    }
                    _ => {}
                }
            }
            "result" => {
                if self.summary.init.is_none() {
                    self.summary.fail("missing_init");
                    return Ok(());
                }
                let Some(result) = head.result else {
                    self.summary.fail("invalid_record");
                    return Ok(());
                };
                let _ = (result.response, result.error, result.usage);
                if !self.check_session(
                    result
                        .conversation_id
                        .as_deref()
                        .or(head.conversation_id.as_deref()),
                ) {
                    return Ok(());
                }
                if self.created_by_bridge && result.num_turns != Some(1) {
                    self.summary.mixed = true;
                }
                let status = result.status.as_deref().unwrap_or("");
                self.summary.terminal = Some(match status {
                    "SUCCESS" => {
                        if length > RECORD_LIMIT {
                            Terminal::TooLarge
                        } else {
                            let env: ResultEnvelope = self.parse(length)?;
                            let text = env.result.response.ok_or(io::ErrorKind::InvalidData)?;
                            if text.len() > ANSWER_LIMIT {
                                Terminal::TooLarge
                            } else {
                                Terminal::Answer(text)
                            }
                        }
                    }
                    "CANCELED" | "INTERRUPTED" => Terminal::Interrupted,
                    _ => {
                        if length <= PROGRESS_LIMIT
                            && let Ok(env) = self.parse::<ResultEnvelope>(length)
                            && let Some(err) = env.result.error.as_deref()
                        {
                            self.summary.error = Some(error_label(err));
                        } else {
                            self.summary.error = Some("antigravity_error");
                        }
                        Terminal::Failed
                    }
                });
            }
            _ => {
                self.summary.fail("unknown_event");
            }
        }
        Ok(())
    }
}

fn line_length(reader: &mut impl BufRead) -> io::Result<(u64, bool)> {
    let mut length = 0;
    loop {
        let buffer = reader.fill_buf()?;
        if buffer.is_empty() {
            return Ok((length, false));
        }
        if let Some(position) = buffer.iter().position(|b| *b == b'\n') {
            return Ok((length + position as u64, true));
        }
        let read = buffer.len();
        length += read as u64;
        reader.consume(read);
    }
}

fn tool_label(name: &str) -> &'static str {
    match name {
        "run_command" | "command_status" | "send_command_input" => "command",
        "write_file"
        | "write_to_file"
        | "edit_file"
        | "replace_file_content"
        | "multi_replace_file_content"
        | "sed_file"
        | "notebook_edit" => "file_change",
        "read_file" | "view_file" | "find_by_name" | "grep_search" | "list_dir" => "read",
        "search_web" | "read_url_content" => "web_search",
        "invoke_subagent" | "run_workflow" => "agent",
        _ => "tool",
    }
}

/// Only fixed labels leave the broker. Raw provider error strings stay inside.
fn error_label(raw: &str) -> &'static str {
    let lower = raw.to_ascii_lowercase();
    if lower.contains("auth") || lower.contains("login") || lower.contains("credential") {
        "authentication_failed"
    } else if lower.contains("rate limit") || lower.contains("rate_limit") {
        "rate_limit"
    } else if lower.contains("quota") {
        "quota_exceeded"
    } else if lower.contains("overload") || lower.contains("unavailable") {
        "overloaded"
    } else if lower.contains("invalid model") || lower.contains("not recognized as a known model") {
        "unknown_model"
    } else if lower.contains("invalid_request") || lower.contains("invalid argument") {
        "invalid_model_request"
    } else {
        "antigravity_error"
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};
    use std::io::Write;

    const CID: &str = "11111111-2222-4333-8444-555555555555";

    fn scan(
        records: &[Value],
        tail: &str,
        expected: Option<&str>,
        created_by_bridge: bool,
    ) -> (Summary, Vec<Step>) {
        let text: String = records.iter().map(|r| format!("{r}\n")).collect();
        let mut random = [0_u8; 8];
        getrandom::fill(&mut random).unwrap();
        let path = std::env::temp_dir().join(format!("agy-scan-{:x}", u64::from_ne_bytes(random)));
        std::fs::write(&path, text + tail).unwrap();
        let mut scanner = Scanner::new(
            File::open(&path).unwrap(),
            expected.map(String::from),
            created_by_bridge,
        );
        std::fs::remove_file(&path).unwrap();
        let steps = scanner.advance(true).unwrap();
        (scanner.summary, steps)
    }

    fn init() -> Value {
        json!({"event":"init","conversation_id":CID,"init":{"cwd":"/w","model":"m","permission_mode":"proceed-in-sandbox","tools":["run_command","read_file"]}})
    }
    fn user(index: u64) -> Value {
        json!({"event":"step_update","step_update":{"conversation_id":CID,"step_index":index,"state":"DONE","step_type":"user_input"}})
    }
    fn result(response: &str, num_turns: u64) -> Value {
        json!({"event":"result","result":{"conversation_id":CID,"status":"SUCCESS","response":response,"num_turns":num_turns}})
    }

    #[test]
    fn complete_new_and_resumed_turns() {
        let tool_active = json!({"event":"step_update","step_update":{"conversation_id":CID,"step_index":2,"state":"ACTIVE","step_type":"tool","tool_name":"read_file","tool_info":{"output":"x".repeat(2<<20)}}});
        let tool_done = json!({"event":"step_update","step_update":{"conversation_id":CID,"step_index":2,"state":"DONE","step_type":"tool","tool_name":"read_file","tool_info":{"output":"x".repeat(2<<20)}}});
        let delta = json!({"event":"step_update","step_update":{"conversation_id":CID,"step_index":3,"state":"ACTIVE","step_type":"agent_response","text_delta":"OK"}});
        let (s, steps) = scan(
            &[
                init(),
                user(0),
                tool_active,
                tool_done,
                delta,
                result("OK", 1),
            ],
            "",
            None,
            true,
        );
        assert!(s.broken.is_none() && !s.mixed);
        assert_eq!(s.terminal, Some(Terminal::Answer("OK".into())));
        assert_eq!(s.init.unwrap().conversation_id, CID);
        // Oversized tool_info is skipped, tool step emitted only once across ACTIVE/DONE.
        assert!(matches!(&steps[..], [Step::Activity("read"), Step::Text(t)] if t == "OK"));

        // Resumed turn allows cumulative num_turns > 1 and harmless system_message.
        let sys = json!({"event":"step_update","step_update":{"conversation_id":CID,"step_index":3,"state":"DONE","step_type":"system_message"}});
        let (s2, _) = scan(
            &[init(), user(2), sys, result("OK", 2)],
            "",
            Some(CID),
            false,
        );
        assert!(s2.broken.is_none() && !s2.mixed);
        assert_eq!(s2.terminal, Some(Terminal::Answer("OK".into())));
    }

    #[test]
    fn mixed_input_and_errors_are_detected() {
        // Two user_input steps in one turn.
        let (s, _) = scan(
            &[init(), user(0), user(2), result("x", 1)],
            "",
            Some(CID),
            true,
        );
        assert!(s.mixed && s.broken.is_none());

        // Bridge-created thread with num_turns != 1.
        let (s, _) = scan(&[init(), user(0), result("x", 2)], "", None, true);
        assert!(s.mixed);

        // Permission denied is reported and not mixed input.
        let denied = json!({"event":"step_update","step_update":{"conversation_id":CID,"step_index":1,"state":"ERROR","step_type":"tool","tool_name":"read_file","tool_info":{"error":{"type":"TOOL_ERROR","message":"Permission denied for read_file(/secret)"}}}});
        let (s, steps) = scan(&[init(), user(0), denied, result("no", 1)], "", None, true);
        assert!(s.broken.is_none() && !s.mixed);
        assert!(steps.contains(&Step::Activity("permission_denied")));

        // Error maps to fixed safe label.
        let err = json!({"event":"result","result":{"conversation_id":CID,"status":"ERROR","error":"secret internal: invalid model foo"}});
        let (s, _) = scan(&[init(), err], "", None, true);
        assert_eq!(s.terminal, Some(Terminal::Failed));
        assert_eq!(s.error, Some("unknown_model"));

        // CANCELED maps to Interrupted.
        let cancel = json!({"event":"result","result":{"conversation_id":CID,"status":"CANCELED"}});
        let (s, _) = scan(&[init(), cancel], "", None, true);
        assert_eq!(s.terminal, Some(Terminal::Interrupted));
    }

    #[test]
    fn contradictory_and_oversized_streams_fail_closed() {
        let mut other = result("a", 1);
        other["result"]["conversation_id"] = json!("99999999-2222-4333-8444-555555555555");
        for records in [
            vec![user(0), result("a", 1)],
            vec![init(), init(), result("a", 1)],
            vec![init(), result("a", 1), result("b", 1)],
            vec![init(), result("a", 1), user(2)],
            vec![init(), other],
            vec![init(), json!({"event":"mystery"})],
        ] {
            assert!(
                scan(&records, "", Some(CID), true).0.broken.is_some(),
                "{records:?}"
            );
        }
        assert!(
            scan(&[init()], "{\"event\":", Some(CID), true)
                .0
                .broken
                .is_some()
        );
        for (size, fits) in [(ANSWER_LIMIT, true), (ANSWER_LIMIT + 1, false)] {
            let (s, _) = scan(&[init(), result(&"a".repeat(size), 1)], "", None, true);
            assert_eq!(matches!(s.terminal, Some(Terminal::Answer(_))), fits);
            assert_eq!(s.terminal == Some(Terminal::TooLarge), !fits);
        }
    }

    #[test]
    fn partial_records_wait_for_newline() {
        let path = std::env::temp_dir().join(format!("agy-partial-{}", std::process::id()));
        let mut file = File::create(&path).unwrap();
        let mut scanner = Scanner::new(File::open(&path).unwrap(), None, true);
        let line = format!("{}\n", init());
        file.write_all(&line.as_bytes()[..20]).unwrap();
        scanner.advance(false).unwrap();
        assert!(scanner.summary.init.is_none() && scanner.summary.broken.is_none());
        file.write_all(&line.as_bytes()[20..]).unwrap();
        scanner.advance(false).unwrap();
        assert!(scanner.summary.init.is_some() && scanner.summary.broken.is_none());
        std::fs::remove_file(path).unwrap();
    }
}
