//! Bounded reader for the `stream-json` output of one turn.
//!
//! Records are parsed directly from the file. Fields that are not needed, such as
//! tool output, are skipped without being held in memory.
use crate::progress::Step;
use serde::{
    Deserialize, Deserializer,
    de::{IgnoredAny, SeqAccess, Visitor},
};
use std::{
    fmt,
    fs::File,
    io::{self, BufRead, BufReader, Read, Seek, SeekFrom},
};

pub const FILE_LIMIT: u64 = 256 * 1024 * 1024;
pub const ANSWER_LIMIT: usize = 4 * 1024 * 1024;
/// Encoded size up to which a record's text may be loaded.
const RECORD_LIMIT: u64 = 32 * 1024 * 1024;
const PROGRESS_LIMIT: u64 = 1024 * 1024;

#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct Init {
    pub session_id: String,
    pub cwd: String,
    pub model: String,
    #[serde(rename = "permissionMode")]
    pub mode: String,
    #[serde(deserialize_with = "count")]
    pub mcp_servers: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Terminal {
    Answer(String),
    TooLarge,
    Failed,
}

#[derive(Debug, Default)]
pub struct Summary {
    pub init: Option<Init>,
    pub terminal: Option<Terminal>,
    /// Input that did not come from this request.
    pub mixed: bool,
    /// The stream is malformed or contradictory. Nothing in it may be trusted.
    pub broken: Option<&'static str>,
    pub error: Option<&'static str>,
}

impl Summary {
    /// The first cause is the useful one.
    fn fail(&mut self, cause: &'static str) {
        self.broken.get_or_insert(cause);
    }
}

/// First pass. Classifies a record of any size with constant memory.
#[derive(Deserialize)]
struct Head {
    #[serde(rename = "type")]
    kind: String,
    #[serde(default)]
    subtype: Option<String>,
    #[serde(default)]
    session_id: Option<String>,
    #[serde(default)]
    parent_tool_use_id: Option<String>,
    #[serde(default)]
    is_error: bool,
    #[serde(default)]
    queued_turn_count: u64,
    #[serde(default)]
    error: Option<Label>,
    /// Added by Claude Code itself, such as a loaded skill or a compaction summary.
    #[serde(default, rename = "isSynthetic")]
    synthetic: bool,
    #[serde(default, rename = "isReplay")]
    replay: bool,
    /// Present on messages of other sessions, channels, people and background tasks.
    #[serde(default)]
    origin: Option<IgnoredAny>,
    /// Whether the message holds nothing but tool results.
    #[serde(default, deserialize_with = "only_tool_results_message")]
    message: bool,
}

#[derive(Deserialize)]
struct HeadMessage {
    #[serde(default, deserialize_with = "only_tool_results")]
    content: bool,
}

/// Other record types carry plain text here, which never counts as tool results.
fn only_tool_results_message<'de, D: Deserializer<'de>>(d: D) -> Result<bool, D::Error> {
    struct V;
    impl<'de> Visitor<'de> for V {
        type Value = bool;
        fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
            f.write_str("a message")
        }
        fn visit_str<E>(self, _: &str) -> Result<bool, E> {
            Ok(false)
        }
        fn visit_unit<E>(self) -> Result<bool, E> {
            Ok(false)
        }
        fn visit_map<A: serde::de::MapAccess<'de>>(self, a: A) -> Result<bool, A::Error> {
            let message =
                HeadMessage::deserialize(serde::de::value::MapAccessDeserializer::new(a))?;
            Ok(message.content)
        }
    }
    d.deserialize_any(V)
}

/// An error label or an arbitrary object, which is skipped.
struct Label(String);

impl<'de> Deserialize<'de> for Label {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = Label;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("an error label")
            }
            fn visit_str<E>(self, v: &str) -> Result<Label, E> {
                Ok(Label(v.into()))
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(self, mut a: A) -> Result<Label, A::Error> {
                while a.next_entry::<IgnoredAny, IgnoredAny>()?.is_some() {}
                Ok(Label(String::new()))
            }
        }
        d.deserialize_any(V)
    }
}

/// True for a non-empty list that contains nothing but tool results.
fn only_tool_results<'de, D: Deserializer<'de>>(d: D) -> Result<bool, D::Error> {
    #[derive(Deserialize)]
    struct Kind {
        #[serde(rename = "type")]
        kind: String,
    }
    struct V;
    impl<'de> Visitor<'de> for V {
        type Value = bool;
        fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
            f.write_str("message content")
        }
        fn visit_str<E>(self, _: &str) -> Result<bool, E> {
            Ok(false)
        }
        fn visit_seq<A: SeqAccess<'de>>(self, mut a: A) -> Result<bool, A::Error> {
            let (mut any, mut all) = (false, true);
            while let Some(block) = a.next_element::<Kind>()? {
                any = true;
                all &= block.kind == "tool_result";
            }
            Ok(any && all)
        }
    }
    d.deserialize_any(V)
}

fn count<'de, D: Deserializer<'de>>(d: D) -> Result<usize, D::Error> {
    Ok(Vec::<IgnoredAny>::deserialize(d)?.len())
}

#[derive(Deserialize)]
struct Answer {
    #[serde(default)]
    result: Option<String>,
}

#[derive(Deserialize)]
struct Assistant {
    message: Blocks,
}
#[derive(Deserialize)]
struct Blocks {
    content: Vec<Block>,
}
#[derive(Deserialize)]
struct Block {
    #[serde(rename = "type")]
    kind: String,
    #[serde(default)]
    text: Option<String>,
    #[serde(default)]
    name: Option<String>,
}

pub struct Scanner {
    file: BufReader<File>,
    offset: u64,
    session: String,
    pub summary: Summary,
}

impl Scanner {
    pub fn new(file: File, session: String) -> Self {
        Self {
            file: BufReader::new(file),
            offset: 0,
            session,
            summary: Summary::default(),
        }
    }

    /// Read all complete records that arrived since the last call. With `end`, a
    /// remaining partial record makes the stream invalid.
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

    fn record(&mut self, length: u64, steps: &mut Vec<Step>) -> io::Result<()> {
        let head: Head = self.parse(length)?;
        if head.session_id.is_some_and(|id| id != self.session) {
            self.summary.fail("other_session");
            return Ok(());
        }
        if self.summary.terminal.is_some() {
            self.summary.fail("record_after_result");
            return Ok(());
        }
        match (head.kind.as_str(), head.subtype.as_deref()) {
            ("system", Some("init")) => {
                let init: Init = self.parse(length)?;
                if init.session_id != self.session {
                    self.summary.fail("other_session");
                }
                if self.summary.init.replace(init).is_some() {
                    self.summary.fail("second_init");
                }
            }
            ("system", Some("permission_denied")) => {
                steps.push(Step::Activity("permission_denied"));
            }
            // Prompts of the turn's own subagents carry the ID of the starting tool call.
            ("user", _) => {
                let own = head.parent_tool_use_id.is_some() || head.synthetic || head.message;
                self.summary.mixed |= !own || head.replay || head.origin.is_some();
            }
            ("assistant", _) => {
                if let Some(Label(label)) = head.error {
                    self.summary.error = Some(reason(&label));
                }
                if length <= PROGRESS_LIMIT
                    && head.parent_tool_use_id.is_none()
                    && self.summary.init.is_some()
                {
                    let message: Assistant = self.parse(length)?;
                    steps.extend(message.message.content.into_iter().filter_map(step));
                }
            }
            ("result", subtype) => {
                self.summary.mixed |= head.queued_turn_count > 0;
                self.summary.terminal = Some(if head.is_error || subtype != Some("success") {
                    if subtype == Some("error_max_turns") {
                        self.summary.error = Some("max_turns");
                    }
                    Terminal::Failed
                } else if length > RECORD_LIMIT {
                    Terminal::TooLarge
                } else {
                    let answer: Answer = self.parse(length)?;
                    let text = answer.result.ok_or(io::ErrorKind::InvalidData)?;
                    if text.len() > ANSWER_LIMIT {
                        Terminal::TooLarge
                    } else {
                        Terminal::Answer(text)
                    }
                });
            }
            _ => {}
        }
        Ok(())
    }
}

/// Length up to the next newline, and whether there was one.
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

/// Only fixed labels leave the broker.
fn reason(label: &str) -> &'static str {
    match label {
        "authentication_failed" => "authentication_failed",
        "billing_error" => "billing_error",
        "rate_limit" => "rate_limit",
        "overloaded" => "overloaded",
        "invalid_request" => "invalid_model_request",
        "model_not_found" => "unknown_model",
        "server_error" => "server_error",
        "max_output_tokens" => "max_output_tokens",
        _ => "claude_error",
    }
}

fn step(block: Block) -> Option<Step> {
    match block.kind.as_str() {
        "text" => block.text.filter(|t| !t.is_empty()).map(Step::Text),
        "thinking" => Some(Step::Activity("reasoning")),
        "tool_use" => Some(Step::Activity(match block.name.as_deref()? {
            "Bash" => "command",
            "Edit" | "Write" | "NotebookEdit" => "file_change",
            "Read" | "Glob" | "Grep" => "read",
            "WebSearch" | "WebFetch" => "web_search",
            "Task" | "Agent" => "agent",
            _ => "tool",
        })),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};
    use std::io::Write;

    const SESSION: &str = "11111111-2222-4333-8444-555555555555";

    fn scan(records: &[Value], tail: &str) -> (Summary, Vec<Step>) {
        let text: String = records.iter().map(|r| format!("{r}\n")).collect();
        scan_text(&(text + tail))
    }
    fn scan_text(text: &str) -> (Summary, Vec<Step>) {
        let mut random = [0_u8; 8];
        getrandom::fill(&mut random).unwrap();
        let path = std::env::temp_dir().join(format!("scan-{:x}", u64::from_ne_bytes(random)));
        std::fs::write(&path, text).unwrap();
        let mut scanner = Scanner::new(File::open(&path).unwrap(), SESSION.into());
        std::fs::remove_file(&path).unwrap();
        let steps = scanner.advance(true).unwrap();
        (scanner.summary, steps)
    }
    fn init() -> Value {
        json!({"type":"system","subtype":"init","session_id":SESSION,"cwd":"/w","model":"m",
            "permissionMode":"dontAsk","mcp_servers":[],"tools":["Bash"]})
    }
    fn assistant(content: Value) -> Value {
        json!({"type":"assistant","session_id":SESSION,"parent_tool_use_id":null,
            "message":{"role":"assistant","content":content}})
    }
    fn user(content: Value) -> Value {
        json!({"type":"user","session_id":SESSION,"parent_tool_use_id":null,
            "message":{"role":"user","content":content}})
    }
    fn tool_result(size: usize) -> Value {
        user(json!([{"type":"tool_result","tool_use_id":"t","content":"x".repeat(size)}]))
    }
    fn result(text: &str) -> Value {
        json!({"type":"result","subtype":"success","is_error":false,"session_id":SESSION,
            "queued_turn_count":0,"result":text})
    }

    #[test]
    fn complete_turn() {
        let (s, steps) = scan(
            &[
                init(),
                json!({"type":"rate_limit_event","session_id":SESSION}),
                assistant(json!([{"type":"tool_use","name":"Bash","input":{"command":"secret"}}])),
                tool_result(10),
                assistant(json!([{"type":"text","text":"done"}])),
                result("done"),
            ],
            "",
        );
        assert!(s.broken.is_none() && !s.mixed);
        assert_eq!(s.terminal, Some(Terminal::Answer("done".into())));
        assert_eq!(s.init.unwrap().mode, "dontAsk");
        assert!(matches!(&steps[..], [Step::Activity("command"), Step::Text(t)] if t == "done"));
    }

    #[test]
    fn denied_permissions_are_reported_and_not_input() {
        let denied = json!({"type":"system","subtype":"permission_denied","session_id":SESSION,
            "tool_name":"Bash","message":"Permission was denied"});
        let (s, steps) = scan(&[init(), denied, result("a")], "");
        assert!(s.broken.is_none() && !s.mixed);
        assert!(matches!(steps[..], [Step::Activity("permission_denied")]));
        let mut text = user(json!([]));
        text["message"] = json!("hi");
        assert!(scan(&[init(), text, result("a")], "").0.mixed);
    }

    #[test]
    fn additional_input_is_detected_at_any_size() {
        for content in [
            json!("hi"),
            json!([{"type":"text","text":"y".repeat(2 << 20)}]),
            json!([{"type":"tool_result"},{"type":"text","text":"hi"}]),
            json!([]),
        ] {
            assert!(scan(&[init(), user(content), result("a")], "").0.mixed);
        }
        let mut queued = result("a");
        queued["queued_turn_count"] = json!(1);
        assert!(scan(&[init(), queued], "").0.mixed);
        let (s, _) = scan(&[init(), tool_result(2 << 20), result("a")], "");
        assert!(!s.mixed && s.broken.is_none());
        let mut own = user(json!([{"type":"text","text":"subagent prompt"}]));
        own["parent_tool_use_id"] = json!("tool");
        assert!(!scan(&[init(), own, result("a")], "").0.mixed);
        let mut skill = user(json!([{"type":"text","text":"skill"}]));
        skill["isSynthetic"] = json!(true);
        assert!(!scan(&[init(), skill.clone(), result("a")], "").0.mixed);
        for (key, value) in [
            ("origin", json!({"kind":"peer"})),
            ("isReplay", json!(true)),
        ] {
            let mut foreign = skill.clone();
            foreign[key] = value;
            assert!(scan(&[init(), foreign, result("a")], "").0.mixed, "{key}");
        }
    }

    #[test]
    fn contradictory_streams_are_broken() {
        let mut other = result("a");
        other["session_id"] = json!("other");
        let mut unnamed = init();
        unnamed.as_object_mut().unwrap().remove("session_id");
        for records in [
            vec![init(), init(), result("a")],
            vec![init(), result("a"), result("b")],
            vec![init(), result("a"), assistant(json!([]))],
            vec![init(), other],
            vec![unnamed, result("a")],
            vec![init(), json!({"no_type":1}), result("a")],
        ] {
            assert!(scan(&records, "").0.broken.is_some(), "{records:?}");
        }
        assert!(scan(&[init()], "{\"type\":").0.broken.is_some());
        assert!(
            scan(&[init(), result("a")], "not json\n")
                .0
                .broken
                .is_some()
        );
    }

    #[test]
    fn errors_and_limits() {
        let mut failed = result("API error");
        failed["is_error"] = json!(true);
        let mut message = assistant(json!([]));
        message["error"] = json!("rate_limit");
        let (s, _) = scan(&[init(), message, failed], "");
        assert_eq!(s.terminal, Some(Terminal::Failed));
        assert_eq!(s.error, Some("rate_limit"));
        // Six encoded bytes per character stay within the encoded limit.
        for (size, fits) in [(ANSWER_LIMIT, true), (ANSWER_LIMIT + 1, false)] {
            let (s, _) = scan(&[init(), result(&"\u{1}".repeat(size))], "");
            assert_eq!(matches!(s.terminal, Some(Terminal::Answer(_))), fits);
            assert_eq!(s.terminal == Some(Terminal::TooLarge), !fits);
        }
    }

    #[test]
    fn partial_records_wait_for_the_rest() {
        let path = std::env::temp_dir().join(format!("partial-{}", std::process::id()));
        let mut file = File::create(&path).unwrap();
        let mut scanner = Scanner::new(File::open(&path).unwrap(), SESSION.into());
        let text = format!("{}\n", init());
        file.write_all(&text.as_bytes()[..20]).unwrap();
        scanner.advance(false).unwrap();
        assert!(scanner.summary.init.is_none() && scanner.summary.broken.is_none());
        file.write_all(&text.as_bytes()[20..]).unwrap();
        scanner.advance(false).unwrap();
        assert!(scanner.summary.init.is_some() && scanner.summary.broken.is_none());
        std::fs::remove_file(path).unwrap();
    }
}
