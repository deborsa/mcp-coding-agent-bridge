//! Bounded, in-memory progress of running jobs. Never a substitute for the result.
use serde_json::{Value, json};
use std::collections::{HashMap, VecDeque};

const JOB_LIMIT: usize = 64 * 1024;
const TOTAL_LIMIT: usize = 2 * 1024 * 1024;
const TEXT_LIMIT: usize = 8 * 1024;
const KEEP_AFTER_END: u64 = 600;
const ENTRY_OVERHEAD: usize = 64;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Step {
    /// Sanitized metadata. Must not contain arguments, paths or output.
    Activity(&'static str),
    /// Provisional assistant text, a weaker disclosure class than the result.
    Text(String),
}

impl Step {
    fn size(&self) -> usize {
        ENTRY_OVERHEAD
            + match self {
                Self::Activity(name) => name.len(),
                Self::Text(text) => text.len(),
            }
    }

    fn encode(&self, sequence: u64) -> Value {
        match self {
            Self::Activity(name) => json!({"seq": sequence, "step": name}),
            Self::Text(text) => json!({"seq": sequence, "text": text, "provisional": true}),
        }
    }
}

#[derive(Default)]
struct Buffer {
    entries: VecDeque<(u64, Step)>,
    last: u64,
    size: usize,
    closed: bool,
    ended: Option<u64>,
}

impl Buffer {
    fn pop(&mut self) -> usize {
        let freed = self.entries.pop_front().map_or(0, |(_, step)| step.size());
        self.size -= freed;
        freed
    }
}

pub struct Progress {
    generation: String,
    jobs: HashMap<String, Buffer>,
    total: usize,
}

#[derive(Debug, Default, PartialEq)]
pub struct Page {
    pub entries: Vec<Value>,
    pub cursor: String,
    pub reset: bool,
}

impl Progress {
    /// The generation changes with every broker start and invalidates old cursors.
    pub fn new(generation: String) -> Self {
        Self {
            generation,
            jobs: HashMap::new(),
            total: 0,
        }
    }

    pub fn push(&mut self, id: &str, step: Step, now: u64) {
        self.expire(now);
        let step = match step {
            Step::Text(text) if text.is_empty() => return,
            Step::Text(mut text) => {
                if text.len() > TEXT_LIMIT {
                    let mut end = TEXT_LIMIT;
                    while !text.is_char_boundary(end) {
                        end -= 1;
                    }
                    text.truncate(end);
                }
                Step::Text(text)
            }
            other => other,
        };
        let job = self.jobs.entry(id.to_owned()).or_default();
        if job.closed {
            return;
        }
        job.last += 1;
        job.size += step.size();
        self.total += step.size();
        job.entries.push_back((job.last, step));
        while job.size > JOB_LIMIT {
            self.total -= job.pop();
        }
        while self.total > TOTAL_LIMIT {
            let Some(largest) = self.jobs.values_mut().max_by_key(|job| job.size) else {
                break;
            };
            self.total -= largest.pop();
        }
    }

    /// Drop everything and refuse later entries, for example after a revocation.
    pub fn close(&mut self, id: &str) {
        let job = self.jobs.entry(id.to_owned()).or_default();
        self.total -= job.size;
        job.entries.clear();
        job.size = 0;
        job.closed = true;
    }

    pub fn end(&mut self, id: &str, now: u64) {
        if let Some(job) = self.jobs.get_mut(id) {
            job.ended.get_or_insert(now);
        }
        self.expire(now);
    }

    fn expire(&mut self, now: u64) {
        let total = &mut self.total;
        self.jobs.retain(|_, job| {
            let keep = job.ended.is_none_or(|at| now < at + KEEP_AFTER_END);
            if !keep {
                *total -= job.size;
            }
            keep
        });
    }

    /// Entries after `cursor`. `text` decides whether provisional text is visible.
    pub fn page(&self, id: &str, cursor: Option<&str>, text: bool, limit: usize) -> Page {
        let position = cursor.map(|value| {
            value
                .split_once(':')
                .filter(|(generation, _)| *generation == self.generation)
                .and_then(|(_, sequence)| sequence.parse::<u64>().ok())
        });
        let job = self.jobs.get(id);
        let last = job.map_or(0, |job| job.last);
        let oldest = job
            .and_then(|job| job.entries.front())
            .map_or(last + 1, |(sequence, _)| *sequence);
        let (after, reset) = match position {
            None => (0, false),
            Some(Some(sequence)) if sequence <= last => (sequence, sequence + 1 < oldest),
            Some(_) => (0, true),
        };
        let mut entries = Vec::new();
        let mut size = 0;
        let mut seen = last.min(after.max(oldest - 1));
        for (sequence, step) in job.into_iter().flat_map(|job| &job.entries) {
            if *sequence <= after {
                continue;
            }
            if text || !matches!(step, Step::Text(_)) {
                let value = step.encode(*sequence);
                let length = value.to_string().len();
                if size + length > limit {
                    break;
                }
                size += length;
                entries.push(value);
            }
            seen = *sequence;
        }
        Page {
            entries,
            cursor: format!("{}:{seen}", self.generation),
            reset,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(value: &str) -> Step {
        Step::Text(value.into())
    }

    #[test]
    fn cursor_continues_and_hides_text_when_disabled() {
        let mut p = Progress::new("g1".into());
        p.push("a", Step::Activity("command"), 1);
        p.push("a", text("hello"), 1);
        let page = p.page("a", None, false, 1000);
        assert_eq!(page.entries.len(), 1);
        assert_eq!(page.cursor, "g1:2");
        assert!(p.page("a", Some("g1:2"), true, 1000).entries.is_empty());
        assert_eq!(p.page("a", Some("g1:1"), true, 1000).entries.len(), 1);
        assert!(!p.page("a", Some("g1:1"), true, 1000).reset);
    }

    #[test]
    fn foreign_generation_and_impossible_position_reset() {
        let mut p = Progress::new("g2".into());
        p.push("a", text("x"), 1);
        for cursor in ["g1:1", "g2:99", "garbage"] {
            let page = p.page("a", Some(cursor), true, 1000);
            assert!(page.reset, "{cursor}");
            assert_eq!(page.entries.len(), 1);
        }
    }

    #[test]
    fn eviction_is_reported_and_memory_stays_bounded() {
        let mut p = Progress::new("g".into());
        for _ in 0..100 {
            p.push("a", text(&"ä".repeat(TEXT_LIMIT)), 1);
        }
        assert!(p.jobs["a"].size <= JOB_LIMIT);
        assert!(p.page("a", Some("g:1"), true, usize::MAX).reset);
        for job in 0..100 {
            for _ in 0..8 {
                p.push(&job.to_string(), text(&"x".repeat(TEXT_LIMIT)), 1);
            }
        }
        assert!(p.total <= TOTAL_LIMIT);
        assert_eq!(p.total, p.jobs.values().map(|job| job.size).sum::<usize>());
    }

    #[test]
    fn close_drops_buffered_and_later_entries() {
        let mut p = Progress::new("g".into());
        p.push("a", text("secret"), 1);
        p.close("a");
        p.push("a", text("later"), 1);
        assert!(p.page("a", None, true, 1000).entries.is_empty());
        assert_eq!(p.total, 0);
    }

    #[test]
    fn ended_jobs_expire() {
        let mut p = Progress::new("g".into());
        p.push("a", text("x"), 1);
        p.end("a", 10);
        p.push("b", text("y"), 10 + KEEP_AFTER_END);
        assert!(!p.jobs.contains_key("a"));
        assert_eq!(p.total, p.jobs["b"].size);
    }
}
