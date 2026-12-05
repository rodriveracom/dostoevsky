//! The conformance driver for this engine. Mirrors `cmd/dost-conform/main.go`: one JSON request in, one JSON reply
//! line out, until end of input. The protocol is described in `cmd/dost-conform/README.md`.
//!
//! Besides the engine requests it serves the test seam (`dostoevsky_core::seam`): `fix_inputs` (`start`, `step`,
//! and `seed` as an unsigned 64-bit number), `advance` (`nanoseconds`), `arm` (`point`, `kill`, `skip`) and `disarm`
//! (which replies `reached`: whether the armed point fired). `fix_inputs` must come before anything is opened. `arm`
//! refuses a name that is not one of the engine's points, and refuses to arm again before `disarm` has reported the
//! point armed before.
//!
//! The node's requests reach `dostoevsky_core`, and the `wf_` requests `dostoevsky_workflow`.

use dostoevsky_core::batch::Limits;
use dostoevsky_core::errors::Error;
use dostoevsky_core::node::{self as engine, Config, Context, Node, Partition, Record};
use dostoevsky_core::publish_batch::Publication;
use dostoevsky_core::seam;
use dostoevsky_core::{repair, upgrade};
pub use dostoevsky_format::gobind::Slice;
use dostoevsky_format::gobind::{
    field_of, members, set_bool, set_bytes, set_int, set_list, set_map, set_string, set_unsigned, Decoded,
};
use dostoevsky_format::gojson::{self, ParseError, Value};
use dostoevsky_format::goquote;
use dostoevsky_workflow::store::{Event, Step, Store};
use std::collections::BTreeMap;
use std::io::{BufRead, Write};
use std::path::Path;
use std::sync::Arc;

#[derive(Debug, Default, Clone, PartialEq)]
pub struct Message {
    pub topic: String,
    pub key: String,
    pub value: Slice<u8>,
    pub id: String,
}

#[derive(Debug, Default, Clone, PartialEq)]
pub struct Floor {
    pub topic: String,
    pub partition: i64,
    pub floor: i64,
}

/// One request. A field the request does not carry keeps its zero value, as in Go.
#[derive(Debug, Default, Clone, PartialEq)]
pub struct Request {
    pub op: String,
    pub dir: String,
    pub segmented: bool,
    pub node: String,
    pub nodes: Slice<String>,
    pub topics: Option<Vec<(String, i64)>>,
    pub items: Slice<Message>,
    pub group: String,
    pub offset: i64,
    pub next: i64,
    pub state: Slice<u8>,
    pub records: i64,
    pub bytes: i64,
    pub floors: Slice<Floor>,
    pub dest: String,
    pub discard_later: bool,
    pub topic: String,
    pub partition: i64,
    pub key: String,
    pub value: Slice<u8>,
    pub id: String,
    // The workflow requests (`wf_...`). `step` is also the clock step of `fix_inputs`.
    pub name: String,
    pub version: i64,
    pub steps: Slice<WorkflowStep>,
    pub run: String,
    pub queue: String,
    pub input: Slice<u8>,
    pub attrs: Option<Vec<(String, String)>>,
    pub lease_ms: i64,
    pub token: String,
    pub failure: Slice<u8>,
    pub step: i64,
    pub after: i64,
    pub limit: i64,
    // The seam requests.
    pub start: i64,
    pub seed: u64,
    pub nanoseconds: i64,
    pub point: String,
    pub kill: bool,
    pub skip: i64,
}

#[derive(Debug, Default, Clone, PartialEq)]
pub struct WorkflowStep {
    pub kind: String,
    pub name: String,
    pub attempts: i64,
    pub backoff_ms: i64,
}

fn unknown<T>(key: &str) -> Decoded<T> {
    Err(format!("json: unknown field {}", goquote::quote(key)))
}

fn message(m: &mut Message, v: &Value) -> Decoded<()> {
    for (key, v) in members(v, "items")?.unwrap_or_default() {
        match field_of(key, &["topic", "key", "value", "id"]) {
            Some("topic") => set_string(&mut m.topic, "topic", v)?,
            Some("key") => set_string(&mut m.key, "key", v)?,
            Some("value") => set_bytes(&mut m.value, "value", v)?,
            Some("id") => set_string(&mut m.id, "id", v)?,
            _ => return unknown(key),
        }
    }
    Ok(())
}

fn floor(f: &mut Floor, v: &Value) -> Decoded<()> {
    for (key, v) in members(v, "floors")?.unwrap_or_default() {
        match field_of(key, &["topic", "partition", "floor"]) {
            Some("topic") => set_string(&mut f.topic, "topic", v)?,
            Some("partition") => set_int(&mut f.partition, "partition", v)?,
            Some("floor") => set_int(&mut f.floor, "floor", v)?,
            _ => return unknown(key),
        }
    }
    Ok(())
}

fn workflow_step(w: &mut WorkflowStep, v: &Value) -> Decoded<()> {
    for (key, v) in members(v, "steps")?.unwrap_or_default() {
        match field_of(key, &["kind", "name", "attempts", "backoff_ms"]) {
            Some("kind") => set_string(&mut w.kind, "kind", v)?,
            Some("name") => set_string(&mut w.name, "name", v)?,
            Some("attempts") => set_int(&mut w.attempts, "attempts", v)?,
            Some("backoff_ms") => set_int(&mut w.backoff_ms, "backoff_ms", v)?,
            _ => return unknown(key),
        }
    }
    Ok(())
}

const FIELDS: [&str; 40] = [
    "op",
    "dir",
    "segmented",
    "node",
    "nodes",
    "topics",
    "items",
    "group",
    "offset",
    "next",
    "state",
    "records",
    "bytes",
    "floors",
    "dest",
    "discard_later",
    "topic",
    "partition",
    "key",
    "value",
    "id",
    "name",
    "version",
    "steps",
    "run",
    "queue",
    "input",
    "attrs",
    "lease_ms",
    "token",
    "failure",
    "step",
    "after",
    "limit",
    "start",
    "seed",
    "nanoseconds",
    "point",
    "kill",
    "skip",
];

/// Binds one JSON value to a request as Go's decoder binds it to the driver's request struct with unknown fields
/// disallowed. `null` gives the zero request. A key is matched by its exact name and otherwise by its folded name. A
/// key given twice is bound twice, onto what the first left: see [`Slice`].
pub fn decode(v: &Value) -> Decoded<Request> {
    let mut q = Request::default();
    for (key, v) in members(v, "request")?.unwrap_or_default() {
        let Some(name) = field_of(key, &FIELDS) else {
            return unknown(key);
        };
        match name {
            "op" => set_string(&mut q.op, name, v)?,
            "dir" => set_string(&mut q.dir, name, v)?,
            "segmented" => set_bool(&mut q.segmented, name, v)?,
            "node" => set_string(&mut q.node, name, v)?,
            "nodes" => set_list(&mut q.nodes, name, v, |s, v| set_string(s, "nodes", v))?,
            "topics" => set_map(&mut q.topics, name, v, |n, v| set_int(n, "topics", v))?,
            "items" => set_list(&mut q.items, name, v, message)?,
            "group" => set_string(&mut q.group, name, v)?,
            "offset" => set_int(&mut q.offset, name, v)?,
            "next" => set_int(&mut q.next, name, v)?,
            "state" => set_bytes(&mut q.state, name, v)?,
            "records" => set_int(&mut q.records, name, v)?,
            "bytes" => set_int(&mut q.bytes, name, v)?,
            "floors" => set_list(&mut q.floors, name, v, floor)?,
            "dest" => set_string(&mut q.dest, name, v)?,
            "discard_later" => set_bool(&mut q.discard_later, name, v)?,
            "topic" => set_string(&mut q.topic, name, v)?,
            "partition" => set_int(&mut q.partition, name, v)?,
            "key" => set_string(&mut q.key, name, v)?,
            "value" => set_bytes(&mut q.value, name, v)?,
            "id" => set_string(&mut q.id, name, v)?,
            "name" => set_string(&mut q.name, name, v)?,
            "version" => set_int(&mut q.version, name, v)?,
            "steps" => set_list(&mut q.steps, name, v, workflow_step)?,
            "run" => set_string(&mut q.run, name, v)?,
            "queue" => set_string(&mut q.queue, name, v)?,
            "input" => set_bytes(&mut q.input, name, v)?,
            "attrs" => set_map(&mut q.attrs, name, v, |s, v| set_string(s, "attrs", v))?,
            "lease_ms" => set_int(&mut q.lease_ms, name, v)?,
            "token" => set_string(&mut q.token, name, v)?,
            "failure" => set_bytes(&mut q.failure, name, v)?,
            "step" => set_int(&mut q.step, name, v)?,
            "after" => set_int(&mut q.after, name, v)?,
            "limit" => set_int(&mut q.limit, name, v)?,
            "start" => set_int(&mut q.start, name, v)?,
            "seed" => set_unsigned(&mut q.seed, u64::MAX, name, v)?,
            "nanoseconds" => set_int(&mut q.nanoseconds, name, v)?,
            "point" => set_string(&mut q.point, name, v)?,
            "kill" => set_bool(&mut q.kill, name, v)?,
            "skip" => set_int(&mut q.skip, name, v)?,
            _ => unreachable!("every name in FIELDS is handled"),
        }
    }
    Ok(q)
}

/// The reply line for a result and an error. A result can come with an error: a refused repair still reports what
/// it found. Field order and omissions are those of the Go driver's reply struct.
pub fn reply(result: Option<Value>, error: Option<&Error>) -> Vec<u8> {
    let mut members = vec![("ok".to_string(), Value::Bool(error.is_none()))];
    if let Some(e) = error {
        members.push(("error".into(), Value::text(e.code())));
        if !e.message().is_empty() {
            members.push(("message".into(), Value::text(e.message())));
        }
    }
    if let Some(r) = result {
        members.push(("result".into(), r));
    }
    gojson::encode_line(&Value::Object(members))
}

/// The driver's state: at most one open node or one open workflow store.
#[derive(Default)]
pub struct Driver {
    node: Option<Arc<Node>>,
    store: Option<Store>,
}

/// One stored record, as the Go driver's `record` struct writes it. The time is nanoseconds since the Unix epoch,
/// as a string so that no reader rounds it; Go's `UnixNano` wraps for a time it cannot hold, and so does this.
fn encode(r: &Record) -> Value {
    let nanos = r
        .time
        .seconds
        .wrapping_mul(1_000_000_000)
        .wrapping_add(i64::from(r.time.nanoseconds));
    Value::Object(vec![
        ("topic".into(), Value::text(r.topic.as_str())),
        ("partition".into(), Value::int(r.number)),
        ("offset".into(), Value::int(r.offset)),
        ("key".into(), Value::text(r.key.as_str())),
        ("value".into(), Value::bytes(r.value.get())),
        ("id".into(), Value::text(r.id.as_str())),
        ("time".into(), Value::text(nanos.to_string())),
    ])
}

/// A journal report, as the Go driver's `report` writes it.
fn report(r: &repair::JournalReport) -> Value {
    Value::map(vec![
        ("size".into(), Value::int(r.size)),
        ("good_bytes".into(), Value::int(r.good_bytes)),
        ("frames".into(), Value::int(r.frames)),
        ("damage".into(), Value::text(r.damage)),
        ("later_frames".into(), Value::int(r.later_frames)),
        ("quarantined".into(), Value::Bool(r.quarantine.is_some())),
    ])
}

fn records(rs: &[Record]) -> Value {
    Value::Array(rs.iter().map(encode).collect())
}

fn done<T>(r: Result<T, Error>, result: impl FnOnce(T) -> Option<Value>) -> (Option<Value>, Result<(), Error>) {
    match r {
        Ok(v) => (result(v), Ok(())),
        Err(e) => (None, Err(e)),
    }
}

impl Driver {
    /// Performs one request. The order of the checks is the Go driver's.
    pub fn run(&mut self, q: &Request) -> (Option<Value>, Result<(), Error>) {
        let ctx = Context::background();
        match q.op.as_str() {
            "fix_inputs" => {
                if self.node.is_some() || self.store.is_some() {
                    return (
                        None,
                        Err(Error::other("dost-conform: fix_inputs comes before anything is opened")),
                    );
                }
                seam::fix(q.start, q.step, q.seed);
                return (None, Ok(()));
            }
            "advance" => {
                seam::advance(q.nanoseconds);
                return (None, Ok(()));
            }
            "arm" => return (None, seam::arm(&q.point, q.kill, q.skip).map_err(Error::other)),
            "disarm" => {
                return (
                    Some(Value::map(vec![("reached".into(), Value::Bool(seam::disarm()))])),
                    Ok(()),
                );
            }
            op if op.starts_with("wf_") => return done(self.workflow(q), |result| result),
            "open" => {
                if self.node.is_some() || self.store.is_some() {
                    return (None, Err(Error::other("dost-conform: a node or store is already open")));
                }
                let config = Config {
                    node: q.node.clone(),
                    nodes: q.nodes.clone(),
                    topics: q.topics.clone(),
                };
                let dir = Path::new(&q.dir);
                let opened = if q.segmented {
                    Node::open_segmented(dir, &config)
                } else {
                    Node::open(dir, &config)
                };
                return done(opened, |n| {
                    let t = n.truncated();
                    self.node = Some(n);
                    Some(Value::map(vec![
                        ("truncated_at".into(), Value::int(t.at)),
                        ("truncated_bytes".into(), Value::int(t.bytes)),
                    ]))
                });
            }
            // These three answer with a result whatever happened: a refused repair still reports what it found.
            "inspect" => {
                let (r, outcome) = repair::inspect_journal(Path::new(&q.dir));
                return (Some(report(&r)), outcome);
            }
            "repair" => {
                let options = repair::RepairOptions {
                    discard_later_frames: q.discard_later,
                };
                let (r, outcome) = repair::repair_journal(Path::new(&q.dir), options);
                return (Some(report(&r)), outcome);
            }
            "upgrade" => {
                let (saved, outcome) = upgrade::upgrade_journal(Path::new(&q.dir));
                let result = Value::map(vec![("saved_copy".into(), Value::Bool(saved.is_some()))]);
                return (Some(result), outcome);
            }
            _ => {}
        }
        let Some(n) = self.node.clone() else {
            return (None, Err(Error::other("dost-conform: no node is open")));
        };
        let p = Partition::new(&q.topic, q.partition);
        match q.op.as_str() {
            "close" => {
                self.node = None;
                (None, n.close())
            }
            "publish" => {
                let m = engine::Message {
                    key: q.key.clone(),
                    value: q.value.get().map(<[u8]>::to_vec),
                    id: q.id.clone(),
                };
                done(n.publish(&ctx, &q.topic, m), |r| Some(encode(&r)))
            }
            "publish_batch" => {
                let items: Vec<Publication> = q
                    .items
                    .get()
                    .unwrap_or_default()
                    .iter()
                    .map(|m| Publication {
                        topic: m.topic.clone(),
                        message: engine::Message {
                            key: m.key.clone(),
                            value: m.value.get().map(<[u8]>::to_vec),
                            id: m.id.clone(),
                        },
                    })
                    .collect();
                // The Go driver returns the result with the error: a refused batch still answers with its list
                // of records, which is then empty.
                let (written, outcome) = match n.publish_batch(&ctx, &items) {
                    Ok(rs) => (rs, Ok(())),
                    Err(e) => (Vec::new(), Err(e)),
                };
                (Some(Value::map(vec![("records".into(), records(&written))])), outcome)
            }
            "read" => done(n.read(&ctx, &p, q.offset, false), |r| Some(encode(&r))),
            "read_batch" => {
                let limits = Limits {
                    records: q.records,
                    bytes: q.bytes,
                };
                done(n.read_batch(&ctx, &p, q.offset, limits, false), |page| {
                    Some(Value::map(vec![
                        ("records".into(), records(&page.records)),
                        ("next".into(), Value::int(page.next)),
                    ]))
                })
            }
            "position" => done(n.position(&ctx, &p, &q.group), |pos| {
                Some(Value::map(vec![
                    ("next".into(), Value::int(pos.next)),
                    ("state".into(), Value::bytes(pos.state.as_deref())),
                ]))
            }),
            "commit_batch" => (
                None,
                n.commit_batch(&ctx, &p, &q.group, q.offset, q.next, q.state.get()),
            ),
            "retain" => {
                let floors: BTreeMap<Partition, i64> = q
                    .floors
                    .get()
                    .unwrap_or_default()
                    .iter()
                    .map(|f| (Partition::new(&f.topic, f.partition), f.floor))
                    .collect();
                (None, n.retain(&ctx, &floors))
            }
            "backup" => (None, n.backup(&ctx, Path::new(&q.dest))),
            "migrate" => (None, n.migrate_segmented(&ctx, Path::new(&q.dest))),
            "verify" => (None, n.verify_segments(&ctx)),
            _ => (None, Err(Error::other(format!("dost-conform: unknown op {}", q.op)))),
        }
    }

    /// What the driver does at the end of its input: closes what is open.
    fn finish(&mut self) -> Result<(), String> {
        if let Some(n) = self.node.take() {
            return n.close().map_err(|e| e.to_string());
        }
        match self.store.take() {
            Some(w) => w.close().map_err(|e| e.to_string()),
            None => Ok(()),
        }
    }
}

/// One history event, as the Go driver's `wfEvent` struct writes it. The time is milliseconds since the Unix
/// epoch, as a string so that no reader rounds it. The data is bytes: it need not be UTF-8.
fn event(e: &Event) -> Value {
    Value::Object(vec![
        ("sequence".into(), Value::int(e.sequence)),
        ("time".into(), Value::text(e.time_millis.to_string())),
        ("kind".into(), Value::text(e.kind.as_str())),
        ("step".into(), Value::int(e.step)),
        ("data".into(), Value::bytes(Some(&e.data))),
    ])
}

impl Driver {
    /// One `wf_` request. Mirrors `cmd/dost-conform/workflow.go`.
    fn workflow(&mut self, q: &Request) -> Result<Option<Value>, Error> {
        if q.op == "wf_open" {
            if self.store.is_some() || self.node.is_some() {
                return Err(Error::other("dost-conform: a node or store is already open"));
            }
            self.store = Some(Store::open(Path::new(&q.dir))?);
            return Ok(None);
        }
        let Some(w) = &self.store else {
            return Err(Error::other("dost-conform: no workflow store is open"));
        };
        match q.op.as_str() {
            "wf_close" => {
                let w = self.store.take().expect("checked above");
                w.close()?;
                Ok(None)
            }
            "wf_register" => {
                let steps: Vec<Step> = q
                    .steps
                    .get()
                    .unwrap_or_default()
                    .iter()
                    .map(|v| Step {
                        kind: v.kind.clone(),
                        name: v.name.clone(),
                        attempts: v.attempts,
                        backoff_millis: v.backoff_ms,
                    })
                    .collect();
                w.register(&q.name, q.version, &steps)?;
                Ok(None)
            }
            "wf_start_once" => {
                let attrs = q.attrs.as_deref().unwrap_or_default();
                let input = q.input.get().unwrap_or_default();
                let created = w.start_once(&q.run, &q.name, q.version, &q.queue, input, attrs)?;
                Ok(Some(Value::map(vec![("created".into(), Value::Bool(created))])))
            }
            "wf_poll" => {
                // Go multiplies the milliseconds into a `time.Duration`, which holds nanoseconds, and refuses
                // what would not fit.
                let most = i64::MAX / 1_000_000;
                if q.lease_ms > most || q.lease_ms < -most {
                    return Err(engine::invalid());
                }
                let task = match w.poll(&q.queue, q.lease_ms)? {
                    None => Value::Null,
                    Some(task) => Value::map(vec![
                        ("run".into(), Value::text(task.run)),
                        ("activity".into(), Value::text(task.activity)),
                        ("token".into(), Value::text(task.token)),
                        ("step".into(), Value::int(task.step)),
                        ("attempt".into(), Value::int(task.attempt)),
                        ("input".into(), Value::bytes(Some(&task.input))),
                    ]),
                };
                Ok(Some(Value::map(vec![("task".into(), task)])))
            }
            "wf_finish" => {
                w.finish(&q.run, &q.token, q.value.get(), q.failure.get().unwrap_or_default())?;
                Ok(None)
            }
            "wf_signal" => {
                w.signal(&q.run, q.step, &q.name, q.value.get().unwrap_or_default())?;
                Ok(None)
            }
            "wf_history" => {
                let events = w.history(&q.run, q.after, q.limit)?;
                // Kinds and data are listed apart because events carry times, which differ between runs.
                Ok(Some(Value::map(vec![
                    (
                        "kinds".into(),
                        Value::Array(events.iter().map(|e| Value::text(e.kind.as_str())).collect()),
                    ),
                    (
                        "data".into(),
                        Value::Array(events.iter().map(|e| Value::bytes(Some(&e.data))).collect()),
                    ),
                    ("events".into(), Value::Array(events.iter().map(event).collect())),
                ])))
            }
            _ => Err(Error::other(format!(
                "dost-conform: unknown op {}",
                goquote::quote(&q.op)
            ))),
        }
    }
}

/// Serves requests until end of input. An error here ends the driver with status 1, as in Go: input that is not
/// JSON, a field the driver does not know, or a value of the wrong type. A request needs no newline after it: it is
/// answered when its value is complete, which for an object is at its closing brace.
pub fn serve(input: &mut impl BufRead, output: &mut impl Write) -> Result<(), String> {
    let mut driver = Driver::default();
    let mut pending: Vec<u8> = Vec::new();
    let mut at_eof = false;
    loop {
        let parsed = match gojson::parse_prefix(&pending, at_eof) {
            Ok(done) => Some(done),
            Err(ParseError::Incomplete) if !at_eof => None,
            Err(ParseError::Incomplete) if pending.iter().all(u8::is_ascii_whitespace) => return driver.finish(),
            Err(ParseError::Incomplete) => return Err("unexpected EOF".into()),
            Err(e) => return Err(e.to_string()),
        };
        let Some((value, used)) = parsed else {
            // Whatever has arrived, not a whole line: a request is answered as soon as its value is complete.
            let arrived = input.fill_buf().map_err(|e| e.to_string())?;
            let count = arrived.len();
            pending.extend_from_slice(arrived);
            input.consume(count);
            at_eof = count == 0;
            continue;
        };
        pending.drain(..used);
        let request = decode(&value)?;
        let (result, outcome) = driver.run(&request);
        output
            .write_all(&reply(result, outcome.as_ref().err()))
            .and_then(|_| output.flush())
            .map_err(|e| e.to_string())?;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dostoevsky_core::errors::Kind;

    /// The test seam belongs to the process: a test that arms a point and a test that writes a store take turns.
    static TURN: std::sync::Mutex<()> = std::sync::Mutex::new(());

    fn turn() -> std::sync::MutexGuard<'static, ()> {
        TURN.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn served(input: &str) -> (String, Result<(), String>) {
        let mut out = Vec::new();
        let status = serve(&mut input.as_bytes(), &mut out);
        (String::from_utf8(out).unwrap(), status)
    }

    #[test]
    fn requests_decode_as_in_go() {
        let v = gojson::parse(br#"{"op":"publish","topic":"t","Partition":3,"value":"aGk=","value":"eW8=","key":null,"items":[{"topic":"a","value":null}],"topics":{"a":1,"b":2,"a":4},"nodes":["n1"],"floors":[{"topic":"a","partition":1,"floor":9}]}"#).unwrap();
        let q = decode(&v).unwrap();
        assert_eq!((q.op.as_str(), q.topic.as_str(), q.partition), ("publish", "t", 3));
        assert_eq!(
            q.value.get(),
            Some(&b"yo"[..]),
            "base64 text replaces what an earlier key gave"
        );
        assert_eq!(q.key, "");
        assert_eq!(
            q.items.get(),
            Some(
                &[Message {
                    topic: "a".into(),
                    ..Default::default()
                }][..]
            )
        );
        assert_eq!(q.topics, Some(vec![("a".into(), 4), ("b".into(), 2)]));
        assert_eq!(
            q.floors.get(),
            Some(
                &[Floor {
                    topic: "a".into(),
                    partition: 1,
                    floor: 9
                }][..]
            )
        );
        let w = decode(&gojson::parse(br#"{"op":"wf_register","name":"n","version":2,"steps":[{"kind":"activity","name":"a","attempts":3,"backoff_ms":10}],"attrs":{"k":"v"},"input":"e30="}"#).unwrap()).unwrap();
        assert_eq!(
            w.steps.get(),
            Some(
                &[WorkflowStep {
                    kind: "activity".into(),
                    name: "a".into(),
                    attempts: 3,
                    backoff_ms: 10
                }][..]
            )
        );
        assert_eq!(
            (w.attrs, w.input.get()),
            (Some(vec![("k".into(), "v".into())]), Some(&b"{}"[..]))
        );
        let f =
            decode(&gojson::parse(br#"{"op":"fix_inputs","start":-5,"step":7,"seed":18446744073709551615}"#).unwrap())
                .unwrap();
        assert_eq!((f.start, f.step, f.seed), (-5, 7, u64::MAX));
        for bad in [
            r#"{"seed":"c2VlZA=="}"#,
            r#"{"seed":-1}"#,
            r#"{"seed":18446744073709551616}"#,
            r#"{"skip":1.5}"#,
            r#"{"kill":1}"#,
            r#"{"steps":[{"nope":1}]}"#,
        ] {
            assert!(decode(&gojson::parse(bad.as_bytes()).unwrap()).is_err(), "{bad}");
        }
        // What Go's binding accepts beyond the plain case. The Go driver's own results for several thousand such
        // requests are replayed in tests/go_vectors.rs; these are the four kinds by name.
        let bound = |text: &str| decode(&gojson::parse(text.as_bytes()).unwrap()).unwrap();
        assert_eq!(
            bound(r#"{"value":[104,105]}"#).value.get(),
            Some(&b"hi"[..]),
            "bytes as numbers"
        );
        let folded = bound("{\"\u{17f}kip\":3,\"\u{212a}ill\":true,\"OP\":\"x\"}");
        assert_eq!(
            (folded.skip, folded.kill, folded.op.as_str()),
            (3, true, "x"),
            "folded names"
        );
        assert_eq!(bound("null"), Request::default(), "null for a request");
        // Go 1.27.0 writes base64 text over the start of the array the field already has, so the byte after it
        // comes back with a later null. Go 1.24.7 made a new array, and the answer there was zero.
        assert_eq!(
            bound(r#"{"value":"aGk=","value":"","value":[null]}"#).value.get(),
            Some(&b"h"[..])
        );
        assert_eq!(
            bound(r#"{"state":[1,2,3],"state":"aGk=","state":[null,null,null]}"#)
                .state
                .get(),
            Some(&[b'h', b'i', 3][..])
        );
        assert_eq!(
            bound(r#"{"value":[1,2,3],"value":"","value":[]}"#).value.get(),
            Some(&[][..])
        );
        assert_eq!(
            bound(r#"{"value":[1,2,3],"value":null,"value":[null]}"#).value.get(),
            Some(&[0][..])
        );
        assert_eq!(
            bound(r#"{"nodes":[null,"b"]}"#).nodes.get(),
            Some(&[String::new(), "b".into()][..])
        );
        let again = bound(r#"{"nodes":["a","b","c"],"nodes":["z"],"nodes":[null,null]}"#);
        assert_eq!(
            again.nodes.get(),
            Some(&["z".to_string(), "b".into()][..]),
            "a repeated key binds onto what the earlier one left, as in Go"
        );
        for bad in [
            r#"{"op":1}"#,
            r#"{"surprise":1}"#,
            r#"{"offset":1.0}"#,
            r#"{"offset":1e2}"#,
            r#"{"offset":"1"}"#,
            r#"{"value":"!"}"#,
            r#"{"items":[{"nope":1}]}"#,
            r#"{"value":[256]}"#,
            r#"{"value":[-0]}"#,
            "{\"o\u{440}\":\"x\"}",
            r#"[]"#,
        ] {
            assert!(decode(&gojson::parse(bad.as_bytes()).unwrap()).is_err(), "{bad}");
        }
    }

    #[test]
    fn replies_are_the_go_driver_s_bytes() {
        assert_eq!(reply(None, None), b"{\"ok\":true}\n");
        let record = Value::Object(vec![
            ("topic".into(), Value::text("t")),
            ("partition".into(), Value::int(0)),
            ("offset".into(), Value::int(7)),
            ("key".into(), Value::text("")),
            ("value".into(), Value::bytes(Some(b"hi"))),
            ("id".into(), Value::text("")),
            ("time".into(), Value::text("1790000000000000000")),
        ]);
        assert_eq!(
            String::from_utf8(reply(Some(record), None)).unwrap(),
            "{\"ok\":true,\"result\":{\"topic\":\"t\",\"partition\":0,\"offset\":7,\"key\":\"\",\"value\":\"aGk=\",\"id\":\"\",\"time\":\"1790000000000000000\"}}\n"
        );
        let refused = Error::new(Kind::LaterFrames, "frames follow the <damage>");
        assert_eq!(
            String::from_utf8(reply(Some(Value::map(vec![("size".into(), Value::int(1))])), Some(&refused))).unwrap(),
            "{\"ok\":false,\"error\":\"later_frames\",\"message\":\"frames follow the \\u003cdamage\\u003e\",\"result\":{\"size\":1}}\n"
        );
    }

    #[test]
    fn the_node_s_requests_reach_the_node() {
        let _turn = turn();
        for segmented in [false, true] {
            let dir = std::env::temp_dir().join(format!("dostoevsky-driver-{segmented}-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            let open = format!(
                r#"{{"op":"open","dir":"{}","segmented":{segmented},"node":"a","nodes":["a"],"topics":{{"t":1}}}}"#,
                dir.display()
            );
            let (out, status) = served(&format!(
                "{open}\n{open}\n{}\n",
                [
                    r#"{"op":"publish","topic":"t","value":"aGk=","id":"one"}"#,
                    r#"{"op":"publish","topic":"t"}"#,
                    r#"{"op":"publish_batch","items":[{"topic":"t","value":"eW8="},{"topic":"nowhere"}]}"#,
                    r#"{"op":"read","topic":"t","offset":0}"#,
                    r#"{"op":"read","topic":"t","offset":2}"#,
                    r#"{"op":"commit_batch","topic":"t","group":"g","offset":0,"next":2,"state":""}"#,
                    r#"{"op":"position","topic":"t","group":"g"}"#,
                    r#"{"op":"position","topic":"t","group":"h"}"#,
                    r#"{"op":"read_batch","topic":"t","offset":1,"records":5,"bytes":100}"#,
                    r#"{"op":"retain","floors":[{"topic":"t","partition":0,"floor":9}]}"#,
                    r#"{"op":"verify"}"#,
                    r#"{"op":"nonsense"}"#,
                ]
                .join("\n")
            ));
            assert_eq!(status, Ok(()));
            let lines: Vec<&str> = out.lines().collect();
            assert_eq!(
                lines[0],
                r#"{"ok":true,"result":{"truncated_at":0,"truncated_bytes":0}}"#
            );
            assert_eq!(
                lines[1],
                r#"{"ok":false,"error":"other","message":"dost-conform: a node or store is already open"}"#
            );
            assert!(
                lines[2].starts_with(
                    r#"{"ok":true,"result":{"topic":"t","partition":0,"offset":0,"key":"","value":"aGk=","id":"one","time":""#
                ),
                "{}",
                lines[2]
            );
            // A value the request does not carry is Go's nil, which is written as null.
            assert!(
                lines[3].contains(r#""offset":1,"key":"","value":null,"id":"""#),
                "{}",
                lines[3]
            );
            // A refused batch still answers with its list of records, which is empty.
            assert_eq!(
                lines[4],
                r#"{"ok":false,"error":"invalid","message":"invalid argument","result":{"records":[]}}"#
            );
            assert!(lines[5].contains(r#""value":"aGk=""#), "{}", lines[5]);
            assert_eq!(
                lines[6],
                r#"{"ok":false,"error":"empty","message":"offset at end of log"}"#
            );
            assert_eq!(lines[7], r#"{"ok":true}"#);
            // A legacy journal keeps an empty state apart from none; a segmented store does not.
            let state = if segmented { "null" } else { r#""""# };
            assert_eq!(
                lines[8],
                format!(r#"{{"ok":true,"result":{{"next":2,"state":{state}}}}}"#)
            );
            assert_eq!(lines[9], r#"{"ok":true,"result":{"next":0,"state":null}}"#);
            assert!(lines[10]
                .starts_with(r#"{"ok":true,"result":{"next":2,"records":[{"topic":"t","partition":0,"offset":1,"#));
            assert_eq!(
                lines[11],
                r#"{"ok":false,"error":"invalid","message":"invalid argument"}"#
            );
            // Verification is a segmented store's; a journal has none.
            let verified = if segmented {
                r#"{"ok":true}"#
            } else {
                r#"{"ok":false,"error":"invalid","message":"invalid argument"}"#
            };
            assert_eq!(lines[12], verified);
            assert_eq!(
                lines[13],
                r#"{"ok":false,"error":"other","message":"dost-conform: unknown op nonsense"}"#
            );
            // The end of the input closed the node: the directory opens again, and holds what was written.
            let (out, status) = served(&format!("{open}\n{}\n", r#"{"op":"read","topic":"t","offset":1}"#));
            assert_eq!(status, Ok(()));
            assert!(out.lines().nth(1).unwrap().contains(r#""offset":1"#), "{out}");
            // The tools for a closed store answer with a result whatever happened.
            let tools = format!(
                "{}\n{}\n{}\n",
                format_args!(r#"{{"op":"inspect","dir":"{}"}}"#, dir.display()),
                format_args!(r#"{{"op":"repair","dir":"{}"}}"#, dir.display()),
                format_args!(r#"{{"op":"upgrade","dir":"{}"}}"#, dir.display()),
            );
            let (out, status) = served(&tools);
            assert_eq!(status, Ok(()));
            let lines: Vec<&str> = out.lines().collect();
            if segmented {
                let refused = r#"{"ok":false,"error":"segmented_journal","message":"use VerifySegments to inspect a segmented store","result":"#;
                assert!(lines[0].starts_with(refused) && lines[1].starts_with(refused), "{out}");
                assert!(lines[0].ends_with(
                    r#"{"damage":"","frames":0,"good_bytes":0,"later_frames":0,"quarantined":false,"size":0}}"#
                ));
                assert!(
                    lines[2].starts_with(r#"{"ok":false,"error":"segmented_journal""#),
                    "{out}"
                );
            } else {
                assert!(
                    lines[0].starts_with(r#"{"ok":true,"result":{"damage":"","frames":4,"good_bytes":"#),
                    "{out}"
                );
                assert_eq!(lines[0], lines[1], "a sound journal is reported and left alone");
                assert_eq!(lines[2], r#"{"ok":true,"result":{"saved_copy":false}}"#);
            }
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    #[test]
    fn serves_until_end_of_input_and_keeps_the_order_of_checks() {
        let _turn = turn();
        let (out, status) = served(
            "{\"op\":\"close\"}\n{\"op\":\"nonsense\"}\n{\"op\":\"open\",\n \"dir\":\"d\",\"segmented\":true}\n\n",
        );
        assert_eq!(status, Ok(()));
        let lines: Vec<&str> = out.lines().collect();
        assert_eq!(
            lines[0],
            r#"{"ok":false,"error":"other","message":"dost-conform: no node is open"}"#
        );
        assert_eq!(
            lines[1], lines[0],
            "an unknown request is refused for the missing node first, as in Go"
        );
        assert_eq!(
            lines[2], r#"{"ok":false,"error":"invalid","message":"invalid argument"}"#,
            "an open that names no node and no topic reaches the node, which refuses it"
        );
        assert_eq!(served("").1, Ok(()));
        let (out, status) = served(concat!(
            "{\"op\":\"wf_poll\",\"queue\":\"q\"}\n{\"op\":\"wf_nonsense\"}\n",
            "{\"op\":\"fix_inputs\",\"start\":1,\"step\":2,\"seed\":3}\n{\"op\":\"advance\",\"nanoseconds\":5}\n",
            "{\"op\":\"arm\",\"point\":\"segment.write\",\"kill\":true,\"skip\":-1}\n{\"op\":\"disarm\"}\n",
            "{\"op\":\"arm\",\"point\":\"p\",\"kill\":false,\"skip\":1}\n"
        ));
        assert_eq!(status, Ok(()));
        let lines: Vec<&str> = out.lines().collect();
        assert_eq!(
            lines[0],
            r#"{"ok":false,"error":"other","message":"dost-conform: no workflow store is open"}"#
        );
        assert_eq!(
            lines[1], lines[0],
            "an unknown workflow request is refused for the missing store first, as in Go"
        );
        assert_eq!(&lines[2..5], [r#"{"ok":true}"#, r#"{"ok":true}"#, r#"{"ok":true}"#]);
        assert_eq!(
            lines[5], r#"{"ok":true,"result":{"reached":false}}"#,
            "armed, never reached"
        );
        assert_eq!(
            lines[6],
            r#"{"ok":false,"error":"other","message":"seam: no point is named \"p\""}"#
        );
        assert_eq!(
            (seam::now_nanos(), seam::now_nanos()),
            (6, 8),
            "start 1, advanced by 5, step 2"
        );
        seam::restore();
        assert!(served("{\"op\":\"close\"").1.is_err());
        assert!(served("{\"op\":\"close\",\"surprise\":1}\n").1.is_err());
        assert!(served("not json\n").1.is_err());
    }
}
