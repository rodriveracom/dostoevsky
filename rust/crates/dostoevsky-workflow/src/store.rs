//! Mirrors `workflow/store.go`: durable, sequential activity workflows in a dedicated segmented directory. `open`
//! starts the owner and `close` releases it. Row 10 of the port.
//!
//! Every change is a transition: one JSON object appended to the workflow log. The state in memory is what the
//! transitions give when they are applied in order, at opening from the log and afterwards as they are made. One
//! thread owns the state. Callers hand it commands; it takes the commands that are already waiting as a group,
//! applies them, appends what they staged as one write, and only then answers them. A failed write stops the
//! store: every later command gets that failure, and what the log holds is decided when it is next opened.

use dostoevsky_core::batch::Limits;
use dostoevsky_core::entry::Record;
use dostoevsky_core::errors::{Error, Kind, Result};
use dostoevsky_core::node::{closed, conflict, invalid, limit, Context, Message, Partition};
use dostoevsky_core::publish_batch::Publication;
use dostoevsky_core::seam;
use dostoevsky_core::workflow_log::WorkflowLog;
use dostoevsky_format::gobind::{
    field_of, members_of_value, set_bytes, set_int, set_int_of, set_list_at, set_map_at, set_string, wrong, Decoded,
    Slice,
};
use dostoevsky_format::gojson::{self, Value, WriteOptions};
use std::collections::{BTreeSet, HashMap, VecDeque};
use std::path::Path;
use std::sync::mpsc;
use std::sync::{Arc, Condvar, Mutex};

const TOPIC: &str = "transitions";
/// The most bytes a transition, an input, a result, a failure or a run's attributes may have.
const TRANSITION_LIMIT: usize = 256 << 10;
/// The longest lease, in milliseconds: what Go's `time.Duration`, a count of nanoseconds, can hold.
pub const MAX_LEASE_MILLIS: i64 = i64::MAX / 1_000_000;
/// How many commands may wait for the owner. Go's channel of 16.
const WAITING: usize = 16;
/// How many commands the owner takes as one group.
const GROUP: usize = 32;

/// Go's `ErrStartConflict`.
pub fn start_conflict() -> Error {
    Error::new(Kind::StartConflict, "run is bound to another start request")
}

/// Go's `ErrStale`.
pub fn stale() -> Error {
    Error::new(Kind::Stale, "stale activity lease")
}

/// Go's `ErrMissing`.
pub fn missing() -> Error {
    Error::new(Kind::Missing, "run does not exist")
}

/// One step of a definition: an activity a worker performs, or a signal the run waits for. Go's `Step`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Step {
    pub kind: String,
    pub name: String,
    pub attempts: i64,
    pub backoff_millis: i64,
}

/// An activity leased to a worker. Go's `Task`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Task {
    pub run: String,
    pub activity: String,
    pub token: String,
    pub step: i64,
    pub attempt: i64,
    /// The value the step before it left, or the run's input: JSON as it was given.
    pub input: Vec<u8>,
}

/// One entry of a run's history. Go's `Event`. The data is the bytes of Go's string: a failure need not be UTF-8.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Event {
    pub sequence: i64,
    pub time_millis: i64,
    pub kind: String,
    pub step: i64,
    pub data: Vec<u8>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
struct Definition {
    name: String,
    version: i64,
}

/// Go's `transition`: what is written to the log. A nil slice or map is written `null`, as Go writes it, so each
/// keeps whether it is nil.
#[derive(Debug, Clone, Default, PartialEq)]
struct Transition {
    signal_name: String,
    signal_step: i64,
    format: i64,
    kind: String,
    at: i64,
    run: String,
    queue: String,
    token: String,
    definition: Definition,
    steps: Slice<Step>,
    /// base64 in JSON, preserving the exact bytes used by `start_once`.
    data: Slice<u8>,
    attrs: Option<Vec<(String, String)>>,
    due: i64,
}

fn object(members: Vec<(&str, Value)>) -> Value {
    Value::Object(members.into_iter().map(|(k, v)| (k.to_string(), v)).collect())
}

fn marshal(v: &Value) -> Vec<u8> {
    let mut out = Vec::new();
    gojson::write_value(&mut out, v, WriteOptions::default());
    out
}

fn attrs_value(attrs: &[(String, String)]) -> Value {
    Value::map(
        attrs
            .iter()
            .map(|(k, v)| (k.clone(), Value::text(v.as_str())))
            .collect(),
    )
}

impl Transition {
    /// Go's `formatVersion`: 2 for anything that has to do with a signal, which an older reader must refuse.
    fn format_version(&self) -> i64 {
        if self.kind == "signal" || self.steps.get().unwrap_or_default().iter().any(|s| s.kind == "signal") {
            2
        } else {
            1
        }
    }

    /// Go's `json.Marshal(t)`: the fields in the order of the struct, the two signal fields left out when zero.
    fn marshal(&self) -> Vec<u8> {
        let mut fields = Vec::new();
        if !self.signal_name.is_empty() {
            fields.push(("SignalName", Value::text(self.signal_name.as_str())));
        }
        if self.signal_step != 0 {
            fields.push(("SignalStep", Value::int(self.signal_step)));
        }
        let steps = match self.steps.get() {
            None => Value::Null,
            Some(steps) => Value::Array(
                steps
                    .iter()
                    .map(|s| {
                        object(vec![
                            ("Kind", Value::text(s.kind.as_str())),
                            ("Name", Value::text(s.name.as_str())),
                            ("Attempts", Value::int(s.attempts)),
                            ("BackoffMillis", Value::int(s.backoff_millis)),
                        ])
                    })
                    .collect(),
            ),
        };
        fields.extend([
            ("Format", Value::int(self.format)),
            ("Kind", Value::text(self.kind.as_str())),
            ("At", Value::int(self.at)),
            ("Run", Value::text(self.run.as_str())),
            ("Queue", Value::text(self.queue.as_str())),
            ("Token", Value::text(self.token.as_str())),
            (
                "Definition",
                object(vec![
                    ("Name", Value::text(self.definition.name.as_str())),
                    ("Version", Value::int(self.definition.version)),
                ]),
            ),
            ("Steps", steps),
            ("Data", Value::bytes(self.data.get())),
            ("Attrs", self.attrs.as_deref().map_or(Value::Null, attrs_value)),
            ("Due", Value::int(self.due)),
        ]);
        marshal(&object(fields))
    }

    /// Go's `json.Unmarshal(value, &t)` into a zero transition.
    fn unmarshal(value: &[u8]) -> Decoded<Transition> {
        let v = gojson::unmarshal(value)?;
        let mut t = Transition::default();
        const FIELDS: [&str; 13] = [
            "SignalName",
            "SignalStep",
            "Format",
            "Kind",
            "At",
            "Run",
            "Queue",
            "Token",
            "Definition",
            "Steps",
            "Data",
            "Attrs",
            "Due",
        ];
        for (key, v) in members_of_value(&v, "workflow.transition")?.unwrap_or_default() {
            let name = format!("transition.{key}");
            match field_of(key, &FIELDS) {
                Some("SignalName") => set_string(&mut t.signal_name, &name, v)?,
                Some("SignalStep") => set_int(&mut t.signal_step, &name, v)?,
                Some("Format") => set_int(&mut t.format, &name, v)?,
                Some("Kind") => set_string(&mut t.kind, &name, v)?,
                Some("At") => set_int_of(&mut t.at, &name, "int64", v)?,
                Some("Run") => set_string(&mut t.run, &name, v)?,
                Some("Queue") => set_string(&mut t.queue, &name, v)?,
                Some("Token") => set_string(&mut t.token, &name, v)?,
                Some("Definition") => match v {
                    Value::Null => {}
                    Value::Object(members) => {
                        for (key, v) in members {
                            let name = format!("{name}.{key}");
                            match field_of(key, &["Name", "Version"]) {
                                Some("Name") => set_string(&mut t.definition.name, &name, v)?,
                                Some("Version") => set_int(&mut t.definition.version, &name, v)?,
                                _ => {}
                            }
                        }
                    }
                    _ => return wrong(&name, v, "workflow.definition"),
                },
                Some("Steps") => set_list_at(&mut t.steps, &name, "[]workflow.Step", v, |at, step, v| {
                    let name = format!("{name}.{at}");
                    let members = match v {
                        Value::Null => return Ok(()),
                        Value::Object(members) => members,
                        _ => {
                            return Err(format!(
                                "json: cannot unmarshal {} into {name} of type workflow.Step",
                                dostoevsky_format::gobind::kind(v)
                            ))
                        }
                    };
                    for (key, v) in members {
                        let name = format!("{name}.{key}");
                        match field_of(key, &["Kind", "Name", "Attempts", "BackoffMillis"]) {
                            Some("Kind") => set_string(&mut step.kind, &name, v)?,
                            Some("Name") => set_string(&mut step.name, &name, v)?,
                            Some("Attempts") => set_int(&mut step.attempts, &name, v)?,
                            Some("BackoffMillis") => set_int_of(&mut step.backoff_millis, &name, "int64", v)?,
                            _ => {}
                        }
                    }
                    Ok(())
                })?,
                Some("Data") => set_bytes(&mut t.data, &name, v)?,
                Some("Attrs") => set_map_at(&mut t.attrs, &name, "map[string]string", v, |key, value, v| {
                    set_string(value, &format!("{name}.{key}"), v)
                })?,
                Some("Due") => set_int_of(&mut t.due, &name, "int64", v)?,
                _ => {}
            }
        }
        Ok(t)
    }
}

/// Go's `run`.
struct Run {
    start: Transition,
    /// The value the next activity receives. Go's `[]byte`, which may be nil.
    value: Slice<u8>,
    step: usize,
    attempt: i64,
    token: String,
    due: i64,
    /// Whether the run is in its queue. Go's `index >= 0`.
    queued: bool,
    history: Vec<Event>,
}

fn bytes_of(data: &Slice<u8>) -> Vec<u8> {
    data.get().unwrap_or_default().to_vec()
}

/// Go's `json.Valid`.
fn valid_json(data: &[u8]) -> bool {
    gojson::parse(data).is_ok()
}

/// Go's `label`: a name of 1 to 256 bytes. A Rust string is always UTF-8, which Go checks.
fn label(v: &str) -> bool {
    !v.is_empty() && v.len() <= 256
}

/// Go's `time.UnixMilli` of the seam's clock.
fn now_millis() -> i64 {
    seam::now_nanos().div_euclid(1_000_000)
}

/// What the owner holds: Go's `Store` without its channels.
#[derive(Default)]
struct State {
    defs: HashMap<Definition, Vec<Step>>,
    runs: HashMap<String, Run>,
    /// Each queue's runs in the order they come due, and by name among those due together. Go keeps a heap with
    /// that order; only its least element is ever looked at.
    queues: HashMap<String, BTreeSet<(i64, String)>>,
    seq: i64,
    pending: Vec<Publication>,
}

impl State {
    /// Go's `replay`: applies every recorded transition. It runs before an older directory format is converted,
    /// so a log that does not replay is left as it was.
    fn replay(&mut self, n: &WorkflowLog) -> Result<()> {
        let ctx = Context::background();
        let p = Partition::new(TOPIC, 0);
        let mut off = 0;
        loop {
            let limits = Limits {
                records: 128,
                bytes: 1 << 20,
            };
            let page = match n.read_batch(&ctx, &p, off, limits, false) {
                Ok(page) => page,
                Err(e) if e.is(Kind::Empty) => return Ok(()),
                Err(e) => return Err(e),
            };
            for r in &page.records {
                let applied = match Transition::unmarshal(r.value.get().unwrap_or_default()) {
                    Ok(t) => self.apply(&t),
                    Err(text) => Err(Error::other(text)),
                };
                if let Err(e) = applied {
                    let text = format!("workflow transition {}: {e}", r.offset);
                    return Err(e.with_message(text));
                }
            }
            off = page.next;
        }
    }

    /// Go's `emit`: applies the transition and stages it for the group's write.
    fn emit(&mut self, mut t: Transition) -> Result<()> {
        t.format = t.format_version();
        let b = t.marshal();
        if b.len() > TRANSITION_LIMIT {
            return Err(limit());
        }
        self.apply(&t)?;
        self.pending.push(Publication {
            topic: TOPIC.into(),
            message: Message {
                key: String::new(),
                value: Some(b),
                id: String::new(),
            },
        });
        Ok(())
    }

    fn event(&mut self, run: &str, t: &Transition, kind: &str, data: Vec<u8>, step: i64) {
        self.seq += 1;
        let event = Event {
            sequence: self.seq,
            time_millis: t.at,
            kind: kind.into(),
            step,
            data,
        };
        self.runs.get_mut(run).expect("a run that exists").history.push(event);
    }

    /// Go's `schedule`: puts the run in its queue, or moves it there, to come due at `due`.
    fn schedule(&mut self, run: &str, due: i64) {
        let r = self.runs.get_mut(run).expect("a run that exists");
        let q = self.queues.entry(r.start.queue.clone()).or_default();
        if r.queued {
            q.remove(&(r.due, run.to_string()));
        }
        r.due = due;
        r.queued = true;
        q.insert((due, run.to_string()));
    }

    /// Go's `remove`.
    fn remove(&mut self, run: &str) {
        let r = self.runs.get_mut(run).expect("a run that exists");
        let q = self.queues.get_mut(&r.start.queue).expect("the queue of a queued run");
        q.remove(&(r.due, run.to_string()));
        r.queued = false;
        if q.is_empty() {
            self.queues.remove(&r.start.queue);
        }
    }

    /// Go's `advance`: the run goes on to its step, which is its end, a signal to wait for, or an activity.
    fn advance(&mut self, run: &str, t: &Transition) {
        let r = self.runs.get_mut(run).expect("a run that exists");
        r.token.clear();
        r.attempt = 0;
        let (step, queued, value) = (r.step, r.queued, bytes_of(&r.value));
        let steps = &self.defs[&r.start.definition];
        if step == steps.len() {
            self.event(run, t, "WorkflowCompleted", value, step as i64);
            if queued {
                self.remove(run);
            }
            return;
        }
        let (kind, name) = (steps[step].kind.clone(), steps[step].name.clone());
        if kind == "signal" {
            if queued {
                self.remove(run);
            }
            self.event(run, t, "SignalWaiting", name.into_bytes(), step as i64);
            return;
        }
        // Go's `json.Marshal` of a map: the keys in order.
        let b = marshal(&object(vec![("due", Value::int(t.at)), ("name", Value::text(name))]));
        self.event(run, t, "ActivityScheduled", b, step as i64);
        self.schedule(run, t.at);
    }

    /// Go's `waiting`: whether the run is at `step` and that step waits for the signal `name`.
    fn waiting(&self, run: &str, name: &str, step: i64) -> bool {
        let Some(r) = self.runs.get(run) else {
            return false;
        };
        if step < 0 || r.step as i64 != step {
            return false;
        }
        let steps = &self.defs[&r.start.definition];
        r.step < steps.len() && steps[r.step].kind == "signal" && steps[r.step].name == name
    }

    /// Go's `apply`: what a transition does to the state, whether it was just made or is read from the log.
    fn apply(&mut self, t: &Transition) -> Result<()> {
        if t.format != t.format_version() {
            return Err(Error::other("unknown workflow format"));
        }
        let run = t.run.as_str();
        match t.kind.as_str() {
            "register" => {
                let steps = t.steps.get().unwrap_or_default();
                if steps.is_empty() || self.defs.contains_key(&t.definition) {
                    return Err(invalid());
                }
                self.defs.insert(t.definition.clone(), steps.to_vec());
            }
            "start" => {
                if self.runs.contains_key(run) || !self.defs.contains_key(&t.definition) {
                    return Err(invalid());
                }
                let r = Run {
                    start: t.clone(),
                    value: t.data.clone(),
                    step: 0,
                    attempt: 0,
                    token: String::new(),
                    due: 0,
                    queued: false,
                    history: Vec::new(),
                };
                self.runs.insert(run.to_string(), r);
                self.event(run, t, "WorkflowStarted", bytes_of(&t.data), 0);
                if let Some(attrs) = t.attrs.as_deref().filter(|attrs| !attrs.is_empty()) {
                    self.event(run, t, "AttributesUpdated", marshal(&attrs_value(attrs)), -1);
                }
                self.advance(run, t);
            }
            "signal" => {
                if !self.waiting(run, &t.signal_name, t.signal_step) || !valid_json(t.data.get().unwrap_or_default()) {
                    return Err(invalid());
                }
                let step = self.runs[run].step;
                self.event(run, t, "SignalReceived", bytes_of(&t.data), step as i64);
                let r = self.runs.get_mut(run).expect("a run that waits");
                r.value = t.data.clone();
                r.step += 1;
                self.advance(run, t);
            }
            "lease" => {
                let Some(r) = self.runs.get_mut(run) else {
                    return Err(invalid());
                };
                if !r.queued || !r.token.is_empty() || t.token.is_empty() {
                    return Err(invalid());
                }
                r.attempt += 1;
                r.token = t.token.clone();
                let (attempt, step) = (r.attempt, r.step);
                self.schedule(run, t.due);
                self.event(run, t, "ActivityStarted", attempt.to_string().into_bytes(), step as i64);
            }
            "finish" | "failure" | "timeout" => {
                let Some(r) = self.runs.get_mut(run) else {
                    return Err(invalid());
                };
                if !r.queued || r.token.is_empty() || t.token != r.token {
                    return Err(invalid());
                }
                let step = r.step;
                if t.kind == "finish" {
                    self.event(run, t, "ActivityCompleted", bytes_of(&t.data), step as i64);
                    let r = self.runs.get_mut(run).expect("a run that exists");
                    r.value = t.data.clone();
                    r.step += 1;
                    self.advance(run, t);
                    return Ok(());
                }
                let mut reason = bytes_of(&t.data);
                if t.kind == "timeout" {
                    self.event(run, t, "ActivityTimedOut", Vec::new(), step as i64);
                    reason = b"lease expired".to_vec();
                } else {
                    self.event(run, t, "ActivityFailed", reason.clone(), step as i64);
                }
                let r = self.runs.get_mut(run).expect("a run that exists");
                r.token.clear();
                let attempts = self.defs[&r.start.definition][step].attempts.max(1);
                if r.attempt >= attempts {
                    self.event(run, t, "WorkflowFailed", reason, step as i64);
                    self.remove(run);
                } else {
                    self.event(run, t, "RetryScheduled", reason, step as i64);
                    self.schedule(run, t.due);
                }
            }
            _ => return Err(invalid()),
        }
        Ok(())
    }
}

/// What a caller asks of the owner. `None` asks it to stop. Go's `command`.
struct Command {
    act: Option<Act>,
    done: mpsc::Sender<Result<()>>,
}
type Act = Box<dyn FnOnce(&mut State) -> Result<()> + Send>;

/// How a group is appended, in place of the log's own `publish_batch`: Go's `appendGroup`, which its tests
/// replace. It is given the log, so that it can append after all.
type AppendGroup = Box<dyn FnMut(&WorkflowLog, &Context, &[Publication]) -> Result<Vec<Record>> + Send>;

/// The commands that wait for the owner, and whether it has stopped. Go's `calls` and `stopped` channels.
#[derive(Default)]
struct Waiting {
    calls: VecDeque<Command>,
    stopped: bool,
}

struct Shared {
    node: WorkflowLog,
    waiting: Mutex<Waiting>,
    /// Signalled when a command arrives, when room is made for one, and when the owner stops.
    changed: Condvar,
    append_group: Mutex<Option<AppendGroup>>,
}

impl Shared {
    fn lock(&self) -> std::sync::MutexGuard<'_, Waiting> {
        self.waiting.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Takes the next command, waiting for one. Go's receive from `calls`.
    fn take(&self) -> Command {
        let mut w = self.lock();
        loop {
            if let Some(c) = w.calls.pop_front() {
                self.changed.notify_all();
                return c;
            }
            w = self.changed.wait(w).unwrap_or_else(|e| e.into_inner());
        }
    }

    /// Go's `serve`: the owner's loop.
    ///
    /// A panic in Go's owner ends the process, with status 2, and no caller receives anything. The two pieces of
    /// work that are not this loop's own, a command and the append of a group, run under [`or_end_the_process`],
    /// while this frame still holds the sender of every caller it has taken: the command's in `c`, the group's
    /// in `group`. Nothing a caller waits on is dropped before the process has ended.
    fn serve(&self, mut state: State) {
        let ctx = Context::background();
        let mut fenced: Option<Error> = None;
        loop {
            // For the test of a panic of this loop's own. Declared before the senders the loop takes, it is
            // dropped after them when the loop unwinds.
            #[cfg(test)]
            let _lingers = tests::Lingers;
            // Drain only commands already waiting. Reserve one maximum-sized command before admitting it. A poll
            // can emit at most 32 small expiry or lease records, every other command emits at most one.
            let first = self.take();
            let available = GROUP.min(1 + self.lock().calls.len());
            let mut group: Vec<(mpsc::Sender<Result<()>>, Result<()>)> = Vec::with_capacity(available);
            let mut next = Some(first);
            let (mut closing, mut encoded) = (false, 0);
            while group.len() < available && encoded < 3 << 20 && state.pending.len() <= 1024 - GROUP {
                let c = next.take().unwrap_or_else(|| self.take());
                let Some(act) = c.act else {
                    group.push((c.done, Ok(())));
                    closing = true;
                    break;
                };
                let mut result = Ok(());
                if fenced.is_none() {
                    let before = state.pending.len();
                    result = or_end_the_process(|| act(&mut state));
                    for item in &state.pending[before..] {
                        encoded += item.message.value.as_ref().map_or(0, Vec::len) + 128;
                    }
                }
                group.push((c.done, result));
            }
            if fenced.is_none() && !state.pending.is_empty() {
                let mut hook = self.append_group.lock().unwrap_or_else(|e| e.into_inner());
                let appended = or_end_the_process(|| match hook.as_mut() {
                    Some(append) => append(&self.node, &ctx, &state.pending),
                    None => self.node.publish_batch(&ctx, &state.pending),
                });
                fenced = appended.err();
            }
            // The same test's panic: the loop's own, with the sender of every caller of the group in `group`.
            #[cfg(test)]
            tests::the_loop_may_panic();
            state.pending.clear();
            for (done, result) in group {
                // A caller that no longer waits is no one's concern.
                let _ = done.send(match &fenced {
                    Some(e) => Err(e.clone()),
                    None => result,
                });
            }
            if closing {
                let mut w = self.lock();
                w.stopped = true;
                // Commands that were not taken are never answered: their callers see the store closed.
                w.calls.clear();
                self.changed.notify_all();
                return;
            }
        }
    }

    /// Go's `call`: hands the owner a command and waits for its answer, or for the owner to stop.
    fn call(&self, act: Option<Act>) -> Result<()> {
        let (done, answer) = mpsc::channel();
        let mut w = self.lock();
        loop {
            if w.stopped {
                return Err(closed());
            }
            if w.calls.len() < WAITING {
                break;
            }
            w = self.changed.wait(w).unwrap_or_else(|e| e.into_inner());
        }
        w.calls.push_back(Command { act, done });
        self.changed.notify_all();
        drop(w);
        match answer.recv() {
            Ok(answered) => answered,
            Err(_) => {
                // The sender went without an answer. When the owner stopped, it had set `stopped` before it
                // dropped any: the store is closed. Otherwise the owner is going down in a panic of its loop's
                // own, and the process ends with it: this caller receives nothing, as in Go.
                let mut w = self.lock();
                while !w.stopped {
                    w = self.changed.wait(w).unwrap_or_else(|e| e.into_inner());
                }
                Err(closed())
            }
        }
    }
}

/// Runs a piece of the owner's work. If it panics, the process ends at once with status 2, Go's status for a
/// panic, after the panic has been reported and before the caller of this function regains control: whatever
/// that caller holds is never dropped.
fn or_end_the_process<R>(work: impl FnOnce() -> R) -> R {
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(work)) {
        Ok(done) => done,
        Err(_) => std::process::exit(2),
    }
}

/// A workflow store. Go's `Store`.
pub struct Store {
    shared: Arc<Shared>,
    /// Go's `once` and `closeErr`.
    closing: Mutex<Closing>,
}

/// The owner's thread until the store is closed, and what closing gave once it is.
struct Closing {
    owner: Option<std::thread::JoinHandle<()>>,
    gave: Option<Result<()>>,
}

impl std::fmt::Debug for Store {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Store")
    }
}

impl Store {
    /// Opens the store in `dir`, replaying what its log holds. Go's `Open`.
    pub fn open(dir: &Path) -> Result<Store> {
        let mut state = State::default();
        let node = WorkflowLog::open_replaying(dir, Some(&mut |n: &WorkflowLog| state.replay(n)))?;
        let shared = Arc::new(Shared {
            node,
            waiting: Mutex::new(Waiting::default()),
            changed: Condvar::new(),
            append_group: Mutex::new(None),
        });
        let owner = shared.clone();
        // A panic of the loop's own, outside a command and an append, ends the process too. A caller whose
        // sender that unwinding drops waits in `call` for an owner that stopped, and this one did not.
        let thread = std::thread::spawn(move || or_end_the_process(|| owner.serve(state)));
        Ok(Store {
            shared,
            closing: Mutex::new(Closing {
                owner: Some(thread),
                gave: None,
            }),
        })
    }

    /// Stops the owner after the commands it has taken, and closes the log. Go's `Close`.
    pub fn close(&self) -> Result<()> {
        let mut closing = self.closing.lock().unwrap_or_else(|e| e.into_inner());
        if closing.gave.is_none() {
            let _ = self.shared.call(None);
            if let Some(owner) = closing.owner.take() {
                let _ = owner.join();
            }
            closing.gave = Some(self.shared.node.close());
        }
        closing.gave.clone().expect("set above")
    }

    /// Runs `act` on the owner's thread and gives what it gave, once what it staged is durable.
    fn call<T: Send + 'static>(&self, act: impl FnOnce(&mut State) -> Result<T> + Send + 'static) -> Result<Option<T>> {
        let out = Arc::new(Mutex::new(None));
        let put = out.clone();
        self.shared.call(Some(Box::new(move |state| {
            let value = act(state)?;
            *put.lock().unwrap_or_else(|e| e.into_inner()) = Some(value);
            Ok(())
        })))?;
        let value = out.lock().unwrap_or_else(|e| e.into_inner()).take();
        Ok(value)
    }

    /// Records a definition: a name, a version, and its steps. The same definition again changes nothing; other
    /// steps under the same name and version are a conflict. Go's `Register`.
    pub fn register(&self, name: &str, version: i64, steps: &[Step]) -> Result<()> {
        if !label(name) || version < 1 || steps.is_empty() || steps.len() > 256 {
            return Err(invalid());
        }
        for v in steps {
            if (v.kind != "activity" && v.kind != "signal")
                || (v.kind == "signal" && (v.attempts != 0 || v.backoff_millis != 0))
                || !label(&v.name)
                || v.attempts < 0
                || v.backoff_millis < 0
                || v.backoff_millis > 1 << 45
            {
                return Err(invalid());
            }
        }
        let key = Definition {
            name: name.into(),
            version,
        };
        let steps = steps.to_vec();
        self.call(move |s| {
            if let Some(prev) = s.defs.get(&key) {
                if *prev != steps {
                    return Err(conflict());
                }
                return Ok(());
            }
            let mut listed = Slice::default();
            listed.set(steps);
            s.emit(Transition {
                kind: "register".into(),
                at: now_millis(),
                definition: key,
                steps: listed,
                ..Transition::default()
            })
        })?;
        Ok(())
    }

    /// Starts the run `id` unless it exists. Whether it was made now; the same request again is not an error,
    /// and another request under the same name is a start conflict. Go's `StartOnce`, whose attributes are a map:
    /// of pairs that repeat a key the last is the key's value, as it would be in the map, and it is that map
    /// which is checked, compared with an earlier start, and written.
    pub fn start_once(
        &self,
        id: &str,
        name: &str,
        version: i64,
        queue: &str,
        input: &[u8],
        attrs: &[(String, String)],
    ) -> Result<bool> {
        if !label(id)
            || !label(name)
            || !label(queue)
            || version < 1
            || input.len() > TRANSITION_LIMIT
            || !valid_json(input)
        {
            return Err(invalid());
        }
        let attrs: Vec<(String, String)> = attrs
            .iter()
            .cloned()
            .collect::<std::collections::BTreeMap<_, _>>()
            .into_iter()
            .collect();
        let mut size = 0;
        for (k, v) in &attrs {
            if !label(k) {
                return Err(invalid());
            }
            size += k.len() + v.len();
            if size > TRANSITION_LIMIT {
                return Err(limit());
            }
        }
        let def = Definition {
            name: name.into(),
            version,
        };
        let (id, queue, input) = (id.to_string(), queue.to_string(), input.to_vec());
        let created = self.call(move |s| {
            if let Some(r) = s.runs.get(&id) {
                let a = &r.start;
                let had = a.attrs.as_deref().unwrap_or_default();
                if a.definition != def
                    || a.queue != queue
                    || a.data.get().unwrap_or_default() != input
                    || had.len() != attrs.len()
                    || attrs
                        .iter()
                        .any(|(k, v)| !had.iter().any(|(old, was)| old == k && was == v))
                {
                    return Err(start_conflict());
                }
                return Ok(false);
            }
            if !s.defs.contains_key(&def) {
                return Err(invalid());
            }
            let mut data = Slice::default();
            data.set(input);
            s.emit(Transition {
                kind: "start".into(),
                at: now_millis(),
                run: id,
                definition: def,
                queue,
                data,
                attrs: Some(attrs),
                ..Transition::default()
            })?;
            Ok(true)
        })?;
        Ok(created.unwrap_or(false))
    }

    /// Leases the activity that has been due longest in `queue`, for `lease_millis`, after expiring the leases
    /// that ran out before it. `None` when nothing is due. Go's `Poll`, which takes a `time.Duration` and uses its
    /// whole milliseconds.
    ///
    /// Go's lease is a `time.Duration`, which holds no more than [`MAX_LEASE_MILLIS`]: a longer one is refused,
    /// and so is one whose deadline is past the last instant a transition can carry. Both are refused before
    /// the poll writes anything.
    pub fn poll(&self, queue: &str, lease_millis: i64) -> Result<Option<Task>> {
        if !label(queue) || !(1..=MAX_LEASE_MILLIS).contains(&lease_millis) {
            return Err(invalid());
        }
        let queue = queue.to_string();
        let task = self.call(move |s| {
            let mut token = String::new();
            for _ in 0..32 {
                let now = now_millis();
                let Some(leased_until) = now.checked_add(lease_millis) else {
                    return Err(invalid());
                };
                let Some((due, run)) = s.queues.get(&queue).and_then(|q| q.first().cloned()) else {
                    return Ok(None);
                };
                if due > now {
                    return Ok(None);
                }
                // Acquire entropy before staging any expirations in this poll.
                if token.is_empty() {
                    let mut b = [0u8; 16];
                    seam::random_bytes(&mut b).map_err(dostoevsky_core::node::from_io)?;
                    token = dostoevsky_format::sha256::hex(&b);
                }
                let r = &s.runs[&run];
                let step = s.defs[&r.start.definition][r.step].clone();
                if !r.token.is_empty() {
                    let expired = r.token.clone();
                    s.emit(Transition {
                        kind: "timeout".into(),
                        run,
                        at: now,
                        due: now.wrapping_add(step.backoff_millis), // Go's sum, which wraps
                        token: expired,
                        ..Transition::default()
                    })?;
                    continue;
                }
                s.emit(Transition {
                    kind: "lease".into(),
                    run: run.clone(),
                    at: now,
                    due: leased_until,
                    token: token.clone(),
                    ..Transition::default()
                })?;
                let r = &s.runs[&run];
                return Ok(Some(Task {
                    run,
                    activity: step.name,
                    token,
                    step: r.step as i64,
                    attempt: r.attempt,
                    input: bytes_of(&r.value),
                }));
            }
            Ok(None)
        })?;
        Ok(task.flatten())
    }

    /// Ends a leased activity with its value, or with a failure when `failure` is not empty. A token that is not
    /// the run's, or whose lease ran out, is stale. Go's `Finish`.
    pub fn finish(&self, id: &str, token: &str, value: Option<&[u8]>, failure: &[u8]) -> Result<()> {
        if value.map_or(0, <[u8]>::len) > TRANSITION_LIMIT || failure.len() > TRANSITION_LIMIT {
            return Err(limit());
        }
        let (id, token, failure) = (id.to_string(), token.to_string(), failure.to_vec());
        let value = value.map(<[u8]>::to_vec);
        self.call(move |s| {
            let Some(r) = s.runs.get(&id) else {
                return Err(missing());
            };
            let now = now_millis();
            if token.is_empty() || r.token != token || r.due <= now {
                return Err(stale());
            }
            let mut t = Transition {
                kind: "finish".into(),
                at: now,
                run: id,
                token,
                ..Transition::default()
            };
            if !failure.is_empty() {
                t.kind = "failure".into();
                t.data.set(failure);
                // Go's sum, which wraps.
                t.due = now.wrapping_add(s.defs[&r.start.definition][r.step].backoff_millis);
            } else {
                // Go's `bytes.Clone` keeps a nil value nil; it is not JSON either way.
                if !valid_json(value.as_deref().unwrap_or_default()) {
                    return Err(invalid());
                }
                if let Some(value) = value {
                    t.data.set(value);
                }
            }
            s.emit(t)
        })?;
        Ok(())
    }

    /// The run's events after the sequence number `after`, at most `limit` of them. A run that does not exist
    /// has none. Go's `History`.
    pub fn history(&self, id: &str, after: i64, limit: i64) -> Result<Vec<Event>> {
        if !(1..=1000).contains(&limit) {
            return Err(invalid());
        }
        let id = id.to_string();
        let events = self.call(move |s| {
            let Some(r) = s.runs.get(&id) else {
                return Ok(Vec::new());
            };
            let from = r.history.partition_point(|e| e.sequence <= after);
            let to = from + (limit as usize).min(r.history.len() - from);
            Ok(r.history[from..to].to_vec())
        })?;
        Ok(events.unwrap_or_default())
    }

    /// Delivers a JSON value to the named wait at the expected zero-based step. Early, repeated and stale signals
    /// are a conflict. The next activity receives the value. A signal is acknowledged after it is durable. Go's
    /// `Signal`.
    pub fn signal(&self, id: &str, step: i64, name: &str, value: &[u8]) -> Result<()> {
        if value.len() > TRANSITION_LIMIT {
            return Err(limit());
        }
        if !label(id) || !label(name) || step < 0 || !valid_json(value) {
            return Err(invalid());
        }
        let (id, name, value) = (id.to_string(), name.to_string(), value.to_vec());
        self.call(move |s| {
            if !s.runs.contains_key(&id) {
                return Err(missing());
            }
            if !s.waiting(&id, &name, step) {
                return Err(conflict());
            }
            let mut data = Slice::default();
            data.set(value);
            s.emit(Transition {
                kind: "signal".into(),
                run: id,
                signal_step: step,
                signal_name: name,
                at: now_millis(),
                data,
                ..Transition::default()
            })
        })?;
        Ok(())
    }
}

#[cfg(test)]
#[path = "store_tests.rs"]
mod tests;
