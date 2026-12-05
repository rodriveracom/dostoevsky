//! The node: one open store, legacy or segmented. Mirrors `node.go`.
//!
//! Go's `Node` guards its state with a read-write lock and wakes the readers that wait on a partition by closing a
//! channel the partition's stream holds. Here the state is [`Inner`] behind a read-write lock, and a waiter sleeps
//! on one condition of the node: every change wakes every waiter, and each looks again, as Go's waiters do after
//! their channel closes. Go's `context.Context` is [`Context`]: a deadline, a flag to cancel, or neither.

use crate::entry::{Checkpoint, Entry};
use crate::errors::{Error, Kind, Result};
use crate::id_index::{producer_id_hash, IdIndex};
use crate::journal::{self, open_journal, Journal, JournalError, Truncation, MAX_FRAME};
use crate::location_index::{self, LocationIndex};
use crate::publish_batch::Publication;
use crate::publish_queue::PublishQueue;
use crate::seam;
use crate::seglayer::{SegError, SegLog};
use crate::upgrade::{legacy_only, upgrade_required};
use dostoevsky_format::frame3::{nanos_to_time, Frame3Error};
use dostoevsky_format::gobind::Slice;
use dostoevsky_format::gotime::Instant;
use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::time::Duration;

pub use crate::entry::{Config, Record};

/// The most bytes a value, or a group's state, may hold. Go's `MaxValue`.
pub const MAX_VALUE: usize = 1 << 20;

/// How many direct locations a stream keeps before it packs them. Go's `locationStride`.
const LOCATION_STRIDE: usize = 32;

// ----- the errors a caller can test for, with Go's texts -----

pub fn invalid() -> Error {
    Error::new(Kind::Invalid, "invalid argument")
}
pub fn not_owner() -> Error {
    Error::new(Kind::Owner, "partition belongs to another node")
}
pub fn limit() -> Error {
    Error::new(Kind::Limit, "size limit exceeded")
}
pub fn closed() -> Error {
    Error::new(Kind::Closed, "node closed")
}
pub fn conflict() -> Error {
    Error::new(Kind::Conflict, "checkpoint or message ID conflict")
}
pub fn expired() -> Error {
    Error::new(Kind::Expired, "offset expired by retention")
}
pub fn empty() -> Error {
    Error::new(Kind::Empty, "offset at end of log")
}
/// Go's `ErrJournalFull`, which is also `ErrLimit`.
pub fn journal_full() -> Error {
    Error::new(Kind::JournalFull, "size limit exceeded: the journal is at its size cap").also(Kind::Limit)
}

/// What Go's `fmt.Errorf("...%w", err)` gives for an error of the journal.
pub(crate) fn from_journal(e: JournalError) -> Error {
    let message = e.to_string();
    match e {
        JournalError::Full => journal_full(),
        JournalError::Limit => limit(),
        JournalError::IncompleteBackup(_) => Error::new(Kind::IncompleteBackup, message),
        JournalError::Marshal(_) => Error::other(message),
        _ => Error::other(message),
    }
}

/// The same for an error of the segment layer.
pub(crate) fn from_seg(e: SegError) -> Error {
    let message = e.to_string();
    match e.root() {
        SegError::Corrupt(_) | SegError::CorruptLog(_) => Error::new(Kind::CorruptLog, message),
        SegError::Frame(Frame3Error::Limit) => limit(),
        SegError::Checkpoint(dostoevsky_format::checkpoint3::CheckpointError::Limit) => limit(),
        _ => Error::other(message),
    }
}

pub fn from_io(e: std::io::Error) -> Error {
    Error::other(crate::errors::go_io_text(&e))
}

/// An error of the system on a path, with Go's wording: the operation, the path, and the system's own words.
pub(crate) fn path_error(op: &str, path: &Path, e: &std::io::Error) -> Error {
    Error::other(format!("{op} {}: {}", path.display(), crate::errors::go_io_text(e)))
}

// ----- Go's context -----

/// What Go's `context.Context` gives the engine: whether the caller has given up. The zero value never does.
#[derive(Debug, Clone, Default)]
pub struct Context {
    deadline: Option<std::time::Instant>,
    cancelled: Option<Arc<AtomicBool>>,
}

/// Cancels the context it was made with.
#[derive(Debug, Clone)]
pub struct Cancel(Arc<AtomicBool>);

impl Cancel {
    pub fn cancel(&self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

impl Context {
    /// Go's `context.Background()`.
    pub fn background() -> Context {
        Context::default()
    }

    /// A context that ends after `after`.
    pub fn with_timeout(after: Duration) -> Context {
        Context {
            deadline: Some(std::time::Instant::now() + after),
            cancelled: None,
        }
    }

    /// A context that ends when the returned handle is told to.
    pub fn with_cancel() -> (Context, Cancel) {
        let flag = Arc::new(AtomicBool::new(false));
        (
            Context {
                deadline: None,
                cancelled: Some(flag.clone()),
            },
            Cancel(flag),
        )
    }

    /// Go's `ctx.Err()`, as a result.
    pub fn err(&self) -> Result<()> {
        if self.cancelled.as_ref().is_some_and(|c| c.load(Ordering::SeqCst)) {
            return Err(Error::other("context canceled"));
        }
        if self.deadline.is_some_and(|d| std::time::Instant::now() >= d) {
            return Err(Error::other("context deadline exceeded"));
        }
        Ok(())
    }

    /// How long a waiter may sleep before it must look at the context again; `None` when it never ends.
    fn tick(&self) -> Option<Duration> {
        let left = self
            .deadline
            .map(|d| d.saturating_duration_since(std::time::Instant::now()));
        match (left, &self.cancelled) {
            (None, None) => None,
            (Some(left), None) => Some(left),
            // A cancellation cannot wake the node's condition, so a waiter that can be cancelled looks again.
            (left, Some(_)) => Some(left.unwrap_or(Duration::MAX).min(Duration::from_millis(2))),
        }
    }
}

// ----- the types of the interface -----

/// Go's `Partition`.
#[derive(Debug, Clone, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Partition {
    pub topic: String,
    pub number: i64,
}

impl Partition {
    pub fn new(topic: &str, number: i64) -> Partition {
        Partition {
            topic: topic.to_string(),
            number,
        }
    }

    pub(crate) fn key(&self) -> crate::logstate::Partition {
        crate::logstate::Partition {
            topic: self.topic.as_bytes().to_vec(),
            number: self.number,
        }
    }
}

/// Go's `Message`. A value of `None` is Go's nil slice, which a record keeps apart from an empty one.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Message {
    pub key: String,
    pub value: Option<Vec<u8>>,
    pub id: String,
}

/// Go's `Position`: the next offset and the most recently committed processor state.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Position {
    pub next: i64,
    pub state: Option<Vec<u8>>,
}

pub(crate) fn slice_of(bytes: Option<Vec<u8>>) -> Slice<u8> {
    let mut s = Slice::default();
    if let Some(b) = bytes {
        s.set(b);
    }
    s
}

pub(crate) fn bytes_of(s: &Slice<u8>) -> &[u8] {
    s.get().unwrap_or_default()
}

pub(crate) fn record_of(p: &Partition, m: Message, offset: i64, time: Instant) -> Record {
    Record {
        topic: p.topic.clone(),
        number: p.number,
        key: m.key,
        value: slice_of(m.value),
        id: m.id,
        offset,
        time,
        zone: 0,
    }
}

/// Go's `name` pattern: `^[a-zA-Z0-9_-]{1,96}$`.
pub(crate) fn valid_name(s: &str) -> bool {
    (1..=96).contains(&s.len()) && s.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_' || c == b'-')
}

fn fnv32a(data: &[u8]) -> u32 {
    data.iter()
        .fold(0x811c_9dc5u32, |h, b| (h ^ u32::from(*b)).wrapping_mul(0x0100_0193))
}

/// Go's `Config.validate`.
fn validate(c: &Config) -> Result<()> {
    let mut seen = std::collections::BTreeSet::new();
    for n in c.nodes.get().unwrap_or_default() {
        if !valid_name(n) || !seen.insert(n.as_str()) {
            return Err(invalid());
        }
    }
    let topics = c.topics.as_deref().unwrap_or_default();
    if !seen.contains(c.node.as_str()) || topics.is_empty() {
        return Err(invalid());
    }
    for (t, n) in topics {
        if !(valid_name(t) || t == "*" && topics.len() == 1) || *n < 1 || *n > 65536 {
            return Err(invalid());
        }
    }
    Ok(())
}

/// Go's `json.Marshal` of a `Config`.
pub(crate) fn config_json(c: &Config) -> Result<Vec<u8>> {
    let whole = Entry {
        config: Some(c.clone()),
        ..Default::default()
    }
    .marshal()
    .map_err(|e| Error::other(e.0))?;
    // `{"Config":` and the closing brace.
    Ok(whole[10..whole.len() - 1].to_vec())
}

/// Go's `json.Unmarshal` into a zero `Config`.
pub fn config_from_json(raw: &[u8]) -> Result<Config> {
    Config::from_json(raw).map_err(Error::other)
}

// ----- a legacy stream -----

fn loc(l: journal::Location) -> location_index::Location {
    location_index::Location { at: l.at, size: l.size }
}

fn jloc(l: location_index::Location) -> journal::Location {
    journal::Location { at: l.at, size: l.size }
}

#[derive(Debug, Default)]
struct RecordTail {
    records: Vec<location_index::Location>,
    packed: Option<LocationIndex>,
    ids: Option<IdIndex>,
}

/// What the node keeps in memory for a partition of a legacy journal. Go's `stream`, without the two fields a
/// segmented store uses (its state is read from the log state where Go keeps a pointer to it) and without the
/// waiters, which the node keeps.
#[derive(Debug, Default)]
pub(crate) struct Stream {
    pub(crate) base: i64,
    first_id: String,
    first: location_index::Location,
    tail: Option<RecordTail>,
    pub(crate) groups: BTreeMap<String, Position>,
    /// A retention seed set `base`; further seeds for it may add groups.
    seeded: bool,
}

impl Stream {
    /// The stream retention builds for a partition: its new floor and its groups, and no records yet.
    pub(crate) fn rebuilt(base: i64, groups: BTreeMap<String, Position>) -> Stream {
        Stream {
            base,
            groups,
            ..Default::default()
        }
    }

    pub(crate) fn count(&self) -> i64 {
        if self.first.size == 0 {
            return 0;
        }
        match &self.tail {
            None => 1,
            Some(t) => match &t.packed {
                Some(packed) => 1 + packed.count(),
                None => 1 + t.records.len() as i64,
            },
        }
    }

    pub(crate) fn location(&self, index: i64) -> journal::Location {
        if index == 0 {
            return jloc(self.first);
        }
        let tail = self.tail.as_ref().expect("a stream with a second record has a tail");
        match &tail.packed {
            Some(packed) => jloc(packed.location(index - 1)),
            None => jloc(tail.records[index as usize - 1]),
        }
    }

    pub(crate) fn add_record_fields(&mut self, id: &str, offset: i64, at: journal::Location) {
        let at = loc(at);
        if self.first.size == 0 {
            (self.first, self.first_id) = (at, id.to_string());
            return;
        }
        let t = self.tail.get_or_insert_with(RecordTail::default);
        if t.packed.is_none() && t.records.len() == LOCATION_STRIDE {
            let mut packed = LocationIndex::default();
            for old in t.records.drain(..) {
                packed.append(old);
            }
            t.packed = Some(packed);
        }
        match t.packed.as_mut() {
            Some(packed) => packed.append(at),
            None => t.records.push(at),
        }
        if !id.is_empty() {
            t.ids
                .get_or_insert_with(IdIndex::default)
                .add(producer_id_hash(id), offset);
        }
    }

    /// The record already stored under a producer ID, if there is one. Go's `storedID`.
    fn stored_id(&self, j: &Journal, id: &str) -> Result<Option<Record>> {
        if id.is_empty() {
            return Ok(None);
        }
        if id == self.first_id {
            return read_record(j, jloc(self.first)).map(Some);
        }
        let Some(ids) = self.tail.as_ref().and_then(|t| t.ids.as_ref()) else {
            return Ok(None);
        };
        for offset in ids.offsets(producer_id_hash(id)) {
            let record = read_record(j, self.location(offset - self.base))?;
            if record.id == id {
                return Ok(Some(record));
            }
        }
        Ok(None)
    }
}

/// Reads the record at a location. Go dereferences the entry's record without looking; an entry that is not a
/// record cannot be at a location the index holds.
fn read_record(j: &Journal, at: journal::Location) -> Result<Record> {
    j.read(at)
        .map_err(from_journal)?
        .record
        .ok_or_else(|| Error::other("the journal entry at a record's location is not a record"))
}

// ----- the node -----

/// The node's state. Go's `Node`, apart from the lock and the publish queue.
pub(crate) struct Inner {
    /// The segment log of a segmented store. It has a lock of its own, as Go's has, so that readers, who share
    /// the node's lock, can use its caches.
    pub(crate) segments: Option<Mutex<SegLog>>,
    pub(crate) roll_bytes: i64,
    /// The journal; `None` once the node is closed.
    pub(crate) j: Option<Journal>,
    pub(crate) cfg: Config,
    nodes: Vec<String>,
    topics: BTreeMap<String, i64>,
    pub(crate) streams: BTreeMap<Partition, Stream>,
    pub(crate) closed: bool,
    /// What opening cut off the end of the journal.
    pub(crate) truncated: Truncation,
    /// Caps the journal; see `set_journal_cap`.
    pub(crate) max_bytes: i64,
    /// The journal's size when the node was closed.
    pub(crate) closed_size: i64,
    /// The journal file the last retention replaced. It stays open until the next retention or the close, as in
    /// Go, so that a descriptor on it never comes to name another file.
    pub(crate) retired: Option<std::fs::File>,
    changed: Arc<Changed>,
}

/// What waiters sleep on: a count of changes, and the condition that announces one.
#[derive(Debug, Default)]
struct Changed {
    count: Mutex<u64>,
    wake: Condvar,
}

fn held<T>(r: std::result::Result<T, std::sync::PoisonError<T>>) -> T {
    r.unwrap_or_else(|e| e.into_inner())
}

/// One open store. Go's `Node`.
pub struct Node {
    pub(crate) inner: RwLock<Inner>,
    changed: Arc<Changed>,
    pub(crate) publishes: PublishQueue,
}

impl std::fmt::Debug for Node {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Node")
    }
}

impl Inner {
    /// Wakes every waiter. Go's `stream.signal`, for the whole node.
    pub(crate) fn signal(&self) {
        *held(self.changed.count.lock()) += 1;
        self.changed.wake.notify_all();
    }

    pub(crate) fn journal(&self) -> &Journal {
        self.j.as_ref().expect("an open node has a journal")
    }

    pub(crate) fn journal_mut(&mut self) -> &mut Journal {
        self.j.as_mut().expect("an open node has a journal")
    }

    /// The segment log, for a caller that holds the node's lock for reading.
    pub(crate) fn seg(&self) -> Option<MutexGuard<'_, SegLog>> {
        self.segments.as_ref().map(|m| held(m.lock()))
    }

    /// Runs `f` with the segment log beside the rest of the state. The caller holds the node's lock for writing.
    pub(crate) fn with_log<T>(&mut self, f: impl FnOnce(&mut Inner, &mut SegLog) -> T) -> T {
        let mut log = held(self.segments.take().expect("a segmented node").into_inner());
        let out = f(self, &mut log);
        self.segments = Some(Mutex::new(log));
        out
    }

    pub(crate) fn owner(&self, p: &Partition) -> Result<&str> {
        let count = self.partition_count(&p.topic);
        if p.number < 0 || p.number >= count {
            return Err(invalid());
        }
        if self.nodes.len() == 1 {
            return Ok(&self.nodes[0]);
        }
        let mut slot = p.number as u64;
        if self.topics.get("*").is_some_and(|n| *n > 0) {
            slot = slot.wrapping_add(u64::from(fnv32a(p.topic.as_bytes())));
        }
        Ok(&self.nodes[(slot % self.nodes.len() as u64) as usize])
    }

    pub(crate) fn partition_count(&self, t: &str) -> i64 {
        match self.topics.get("*") {
            Some(count) if *count > 0 => {
                if valid_name(t) {
                    *count
                } else {
                    0
                }
            }
            _ => self.topics.get(t).copied().unwrap_or(0),
        }
    }

    pub(crate) fn partition(&self, t: &str, key: &str) -> Result<Partition> {
        match self.partition_count(t) {
            0 => Err(invalid()),
            1 => Ok(Partition::new(t, 0)),
            c => Ok(Partition::new(t, i64::from(fnv32a(key.as_bytes()) % c as u32))),
        }
    }

    /// Where the partition's records begin and end. Go's `streamBounds`.
    pub(crate) fn stream_bounds(&self, p: &Partition) -> (i64, i64) {
        if let Some(log) = self.seg() {
            return Self::bounds_in(&log, p);
        }
        self.streams.get(p).map_or((0, 0), |s| (s.base, s.base + s.count()))
    }

    pub(crate) fn bounds_in(log: &SegLog, p: &Partition) -> (i64, i64) {
        let state = log.state();
        state
            .pid(&p.key())
            .and_then(|pid| state.part(pid))
            .map_or((0, 0), |ps| (ps.base, ps.next))
    }

    /// A group's position in a partition; the zero position when there is none.
    fn group(&self, p: &Partition, g: &str) -> Position {
        if let Some(log) = self.seg() {
            let state = log.state();
            return state
                .pid(&p.key())
                .and_then(|pid| state.part(pid))
                .and_then(|ps| ps.groups.get(g.as_bytes()))
                .map_or_else(Position::default, |pos| Position {
                    next: pos.next,
                    state: pos.state.clone(),
                });
        }
        self.streams
            .get(p)
            .and_then(|s| s.groups.get(g))
            .cloned()
            .unwrap_or_default()
    }

    /// The checks Go's `stream` makes before it hands out a partition's stream: the node is open and the
    /// partition is this node's.
    pub(crate) fn check_stream(&self, p: &Partition) -> Result<()> {
        if self.closed {
            return Err(closed());
        }
        if self.owner(p)? != self.cfg.node {
            return Err(not_owner());
        }
        Ok(())
    }

    /// Replays one Record frame from the fields replay needs. Go's `indexRecord`.
    fn index_record(&mut self, p: &Partition, offset: i64, id: &str, at: journal::Location) -> Result<()> {
        self.check_stream(p)?;
        let s = self.streams.entry(p.clone()).or_default();
        if offset != s.base + s.count() {
            return Err(conflict());
        }
        s.add_record_fields(id, offset, at);
        self.signal();
        Ok(())
    }

    /// Applies one journal entry to the index. Go's `index`.
    fn index(&mut self, e: &Entry, at: journal::Location) -> Result<()> {
        if let Some(seed) = &e.seed {
            let p = Partition::new(&seed.topic, seed.number);
            self.check_stream(&p)?;
            let s = self.streams.entry(p).or_default();
            if seed.base < 0 || s.count() != 0 {
                return Err(conflict());
            }
            if s.seeded {
                if s.base != seed.base {
                    return Err(conflict());
                }
            } else if s.base != 0 || !s.groups.is_empty() {
                return Err(conflict());
            }
            // A partition's groups may arrive in several seed frames of the same base. Go adds them in the order
            // of its map, which is no order, and stops at the first that is there already; here the order is that
            // of the names.
            let mut groups: Vec<_> = seed.groups.iter().flatten().collect();
            groups.sort_by(|a, b| a.0.cmp(&b.0));
            for (g, pos) in groups {
                if s.groups.contains_key(g) {
                    return Err(conflict());
                }
                s.groups.insert(
                    g.clone(),
                    Position {
                        next: pos.next,
                        state: pos.state.get().map(<[u8]>::to_vec),
                    },
                );
            }
            s.base = seed.base;
            s.seeded = true;
            return Ok(());
        }
        if let Some(r) = &e.record {
            return self.index_record(&Partition::new(&r.topic, r.number), r.offset, &r.id, at);
        }
        if let Some(c) = &e.check {
            let p = Partition::new(&c.topic, c.number);
            self.check_stream(&p)?;
            let s = self.streams.entry(p).or_default();
            let expected = c.expected.unwrap_or(c.next.wrapping_sub(1));
            let at_now = s.groups.get(&c.group).map_or(0, |pos| pos.next);
            if expected != at_now || c.next <= expected || c.next > s.base + s.count() {
                return Err(conflict());
            }
            s.groups.insert(
                c.group.clone(),
                Position {
                    next: c.next,
                    state: c.state.get().map(<[u8]>::to_vec),
                },
            );
            return Ok(());
        }
        if e.fence != 0 {
            return Ok(());
        }
        Err(Error::other("unknown journal entry"))
    }

    /// Writes one record. The caller holds the node's lock for writing. Go's `publishLocked`.
    pub(crate) fn publish_locked(&mut self, ctx: &Context, p: &Partition, m: Message) -> Result<Record> {
        if self.segments.is_some() {
            let item = Publication {
                topic: p.topic.clone(),
                message: m,
            };
            let mut records = self.publish_batch_locked(ctx, std::slice::from_ref(&item))?;
            return Ok(records.remove(0));
        }
        ctx.err()?;
        self.check_stream(p)?;
        let (base, count) = self.streams.get(p).map_or((0, 0), |s| (s.base, s.count()));
        if let Some(s) = self.streams.get(p) {
            if let Some(prior) = s.stored_id(self.journal(), &m.id)? {
                if prior.key != m.key || bytes_of(&prior.value) != m.value.as_deref().unwrap_or_default() {
                    return Err(conflict());
                }
                return Ok(prior);
            }
        }
        let r = record_of(p, m, base + count, nanos_to_time(seam::now_nanos()));
        let entry = Entry {
            record: Some(r),
            ..Default::default()
        };
        let ceiling = self.max_bytes;
        // A refused write keeps no memory of the partition: the stream is made only once a record is in it.
        let at = self
            .journal_mut()
            .append_within(&entry, ceiling)
            .map_err(from_journal)?;
        let r = entry.record.expect("set above");
        self.streams
            .entry(p.clone())
            .or_default()
            .add_record_fields(&r.id, r.offset, at);
        self.signal();
        Ok(r)
    }

    /// Go's `publishBatchLocked`.
    pub(crate) fn publish_batch_locked(&mut self, ctx: &Context, items: &[Publication]) -> Result<Vec<Record>> {
        if self.closed {
            return Err(closed());
        }
        if self.segments.is_some() {
            return self.with_log(|n, log| n.segment_batch(log, ctx, items));
        }
        self.journal().check().map_err(from_journal)?;
        let mut records: Vec<Record> = vec![Record::default(); items.len()];
        let mut seen: HashMap<(Partition, String), usize> = HashMap::new();
        let mut counts: BTreeMap<Partition, i64> = BTreeMap::new();
        let mut writes: Vec<(usize, journal::Location)> = Vec::new();
        let mut frames: Vec<u8> = Vec::new();
        let mut input_bytes = 0usize;
        let end = self.journal().end();
        for (i, item) in items.iter().enumerate() {
            ctx.err()?;
            let m = &item.message;
            let value = m.value.as_deref().unwrap_or_default();
            if value.len() > MAX_VALUE || m.key.len() > 4096 || m.id.len() > 256 {
                return Err(limit());
            }
            input_bytes += value.len() + m.key.len() + m.id.len() + item.topic.len();
            if input_bytes > MAX_FRAME {
                return Err(limit());
            }
            let p = self.partition(&item.topic, &m.key)?;
            if self.owner(&p)? != self.cfg.node {
                return Err(not_owner());
            }
            let s = self.streams.get(&p);
            let base = s.map_or(0, |s| s.base + s.count());
            if !m.id.is_empty() {
                let k = (p.clone(), m.id.clone());
                let prior = match (seen.get(&k), s) {
                    (Some(j), _) => Some(records[*j].clone()),
                    (None, Some(s)) => s.stored_id(self.journal(), &m.id)?,
                    (None, None) => None,
                };
                if let Some(prior) = prior {
                    if prior.key != m.key || bytes_of(&prior.value) != value {
                        return Err(conflict());
                    }
                    records[i] = prior;
                    continue;
                }
                seen.insert(k, i);
            }
            let count = counts.entry(p.clone()).or_default();
            records[i] = record_of(&p, m.clone(), base + *count, nanos_to_time(seam::now_nanos()));
            *count += 1;
            let start = frames.len();
            let entry = Entry {
                record: Some(std::mem::take(&mut records[i])),
                ..Default::default()
            };
            let appended = journal::append_encoded_frame(&mut frames, &entry, MAX_FRAME);
            records[i] = entry.record.expect("set above");
            appended.map_err(from_journal)?;
            writes.push((
                i,
                journal::Location {
                    at: end + start as i64 + 20,
                    size: (frames.len() - start - 20) as i64,
                },
            ));
        }
        if !writes.is_empty() {
            if self.max_bytes > 0 && end + frames.len() as i64 > self.max_bytes {
                return Err(journal_full()); // before any write: the whole batch is refused
            }
            self.journal_mut().write_frames(&frames).map_err(from_journal)?;
            for (i, at) in writes {
                let r = &records[i];
                self.index_record(&Partition::new(&r.topic, r.number), r.offset, &r.id.clone(), at)?;
            }
        }
        Ok(records)
    }
}

impl Node {
    pub(crate) fn read_lock(&self) -> RwLockReadGuard<'_, Inner> {
        held(self.inner.read())
    }

    pub(crate) fn write_lock(&self) -> RwLockWriteGuard<'_, Inner> {
        held(self.inner.write())
    }

    /// Creates or recovers a node. A directory can have one open writer. Go's `Open`.
    pub fn open(dir: &Path, c: &Config) -> Result<Arc<Node>> {
        open_node_format(dir, c, false)
    }

    /// Creates an opt-in segmented store, or reopens one. An existing JSON journal requires an explicit copy
    /// into another directory. Go's `OpenSegmented`.
    pub fn open_segmented(dir: &Path, c: &Config) -> Result<Arc<Node>> {
        open_node_format(dir, c, true)
    }

    /// What opening removed: an incomplete final frame, an append that was interrupted and so was not
    /// acknowledged. Go's `Truncated`.
    pub fn truncated(&self) -> Truncation {
        self.read_lock().truncated
    }

    /// Go's `Close`.
    pub fn close(&self) -> Result<()> {
        let mut n = self.write_lock();
        if n.closed {
            return Ok(());
        }
        n.closed = true;
        n.signal();
        n.closed_size = match n.segments.take() {
            Some(log) => {
                let log = held(log.into_inner());
                let bytes = log.bytes;
                log.close();
                bytes
            }
            None => n.journal().end(),
        };
        n.j = None;
        n.retired = None;
        Ok(())
    }

    /// Routes by key. An optional ID makes retries idempotent within a partition. Go's `Publish`.
    ///
    /// Go refuses a key or an ID that is not valid UTF-8; a `String` cannot hold one.
    pub fn publish(self: &Arc<Self>, ctx: &Context, topic: &str, m: Message) -> Result<Record> {
        let p = self.read_lock().partition(topic, &m.key)?;
        if m.value.as_ref().map_or(0, Vec::len) > MAX_VALUE || m.id.len() > 256 || m.key.len() > 4096 {
            return Err(limit());
        }
        self.schedule_publish(ctx, p, m)
    }

    /// Returns one record. With `wait` it sleeps until the offset exists or the context ends. Go's `Read`.
    pub fn read(&self, ctx: &Context, p: &Partition, offset: i64, wait: bool) -> Result<Record> {
        if offset < 0 {
            return Err(invalid());
        }
        loop {
            ctx.err()?;
            {
                let n = self.read_lock();
                if n.closed {
                    return Err(closed());
                }
                if n.owner(p)? != n.cfg.node {
                    return Err(not_owner());
                }
                let (base, next) = n.stream_bounds(p);
                if offset < base {
                    return Err(expired());
                }
                if offset < next {
                    if let Some(mut log) = n.seg() {
                        return Inner::segment_record(&mut log, p, offset);
                    }
                    let at = n.streams[p].location(offset - base);
                    return read_record(n.journal(), at);
                }
            }
            if !wait {
                return Err(empty());
            }
            self.sleep(ctx, p, offset)?;
        }
    }

    /// Waits until the partition changes or the context ends. It returns at once when the offset already
    /// exists. The caller looks at both again. Go's `sleep`.
    fn sleep(&self, ctx: &Context, p: &Partition, offset: i64) -> Result<()> {
        let seen = {
            let n = self.write_lock();
            n.check_stream(p)?;
            if offset < n.stream_bounds(p).1 {
                return Ok(());
            }
            let count = *held(self.changed.count.lock());
            count
        };
        let mut count = held(self.changed.count.lock());
        while *count == seen && ctx.err().is_ok() {
            count = match ctx.tick() {
                None => held(self.changed.wake.wait(count)),
                Some(tick) => held(self.changed.wake.wait_timeout(count, tick)).0,
            };
        }
        Ok(())
    }

    /// Returns once a read of the offset would no longer find the end of the log: the record exists, or
    /// retention has passed it. It reads nothing. Go's `Await`.
    pub fn wait_for(&self, ctx: &Context, p: &Partition, offset: i64) -> Result<()> {
        if offset < 0 {
            return Err(invalid());
        }
        loop {
            ctx.err()?;
            {
                let n = self.read_lock();
                if n.closed {
                    return Err(closed());
                }
                if n.owner(p)? != n.cfg.node {
                    return Err(not_owner());
                }
                if offset < n.stream_bounds(p).1 {
                    return Ok(());
                }
            }
            self.sleep(ctx, p, offset)?;
        }
    }

    /// Go's `Position`.
    pub fn position(&self, ctx: &Context, p: &Partition, g: &str) -> Result<Position> {
        if !valid_name(g) {
            return Err(invalid());
        }
        let n = self.write_lock();
        n.check_stream(p)?;
        let pos = n.group(p, g);
        ctx.err()?;
        Ok(pos)
    }

    /// Advances exactly one offset and replaces this group's state for the partition. Go's `Commit`.
    pub fn commit(&self, ctx: &Context, p: &Partition, g: &str, offset: i64, state: Option<&[u8]>) -> Result<()> {
        self.commit_batch(ctx, p, g, offset, offset.wrapping_add(1), state)
    }

    /// Go's `CommitBatch`.
    pub fn commit_batch(
        &self,
        ctx: &Context,
        p: &Partition,
        g: &str,
        offset: i64,
        next: i64,
        state: Option<&[u8]>,
    ) -> Result<()> {
        if !valid_name(g) || offset < 0 || next <= offset {
            return Err(invalid());
        }
        if state.map_or(0, <[u8]>::len) > MAX_VALUE {
            return Err(limit());
        }
        let mut n = self.write_lock();
        n.check_stream(p)?;
        ctx.err()?;
        if n.group(p, g).next != offset || next > n.stream_bounds(p).1 {
            return Err(conflict());
        }
        let check = Checkpoint {
            expected: (next != offset + 1).then_some(offset),
            topic: p.topic.clone(),
            number: p.number,
            group: g.to_string(),
            next,
            state: slice_of(state.map(<[u8]>::to_vec)),
        };
        if n.segments.is_some() {
            return n.with_log(|n, log| n.segment_commit(log, &check));
        }
        let entry = Entry {
            check: Some(check),
            ..Default::default()
        };
        let ceiling = n.commit_ceiling();
        let at = n.journal_mut().append_within(&entry, ceiling).map_err(from_journal)?;
        n.index(&entry, at)
    }
}

/// Go's `openNodeFormat`.
impl Inner {
    /// The state of a node with the configuration `own` and nothing opened yet.
    pub(crate) fn bare(own: Config) -> Inner {
        Inner {
            segments: None,
            roll_bytes: 0,
            j: None,
            nodes: own.nodes.get().unwrap_or_default().to_vec(),
            topics: own.topics.iter().flatten().cloned().collect(),
            cfg: own,
            streams: BTreeMap::new(),
            closed: false,
            truncated: Truncation::default(),
            max_bytes: 0,
            closed_size: 0,
            retired: None,
            changed: Arc::new(Changed::default()),
        }
    }
}

impl Node {
    /// The node over state that was opened.
    pub(crate) fn over(n: Inner) -> Arc<Node> {
        Arc::new(Node {
            changed: n.changed.clone(),
            inner: RwLock::new(n),
            publishes: PublishQueue::default(),
        })
    }
}

fn open_node_format(dir: &Path, c: &Config, segmented: bool) -> Result<Arc<Node>> {
    validate(c)?;
    let raw = config_json(c)?;
    let own = config_from_json(&raw)?;
    let mut j = open_journal(dir).map_err(from_journal)?;
    let mut n = Inner::bare(own);
    let dir: PathBuf = dir.to_path_buf();
    if !n.open_segments(&j, &dir, &raw, segmented, false)? {
        // Before recovery, which writes: a journal that needs an upgrade is not touched.
        if legacy_only(j.file()).map_err(from_io)? {
            return Err(upgrade_required(&dir));
        }
        recover_legacy(&mut n, &mut j)?;
        n.truncated = j.torn();
    }
    n.j = Some(j);
    Ok(Node::over(n))
}

/// Replays a legacy journal into the index, then writes the manifest if the configuration has more topics than
/// the journal declares, and the fence if the journal has none.
fn recover_legacy(n: &mut Inner, j: &mut Journal) -> Result<()> {
    struct Replay<'a> {
        n: &'a mut Inner,
        declared: usize,
        /// The error a callback refused a frame with: recovery reports its text, and this keeps its kinds.
        refused: Option<Error>,
    }
    let replay = std::cell::RefCell::new(Replay {
        n,
        declared: 0,
        refused: None,
    });
    let refuse = |e: Error| {
        let text = e.message().to_string();
        replay.borrow_mut().refused = Some(e);
        text
    };
    let recovered = j.recover(
        Some(&mut |scanned, at| {
            if replay.borrow().declared == 0 {
                return Err(refuse(Error::other("missing manifest")));
            }
            let p = Partition::new(scanned.topic, scanned.number);
            let indexed = replay.borrow_mut().n.index_record(&p, scanned.offset, scanned.id, at);
            indexed.map_err(refuse)
        }),
        &mut |entry, at| {
            if let Some(saved) = &entry.config {
                let mut r = replay.borrow_mut();
                if saved.node != r.n.cfg.node || saved.nodes.get().unwrap_or_default() != r.n.nodes {
                    drop(r);
                    return Err(refuse(Error::other("data directory node layout mismatch")));
                }
                // Go names whichever topic its map gives first; here it is the first by name.
                let mut topics: Vec<_> = saved.topics.iter().flatten().collect();
                topics.sort();
                for (topic, count) in &topics {
                    if r.n.topics.get(topic).copied().unwrap_or(0) != *count {
                        drop(r);
                        return Err(refuse(Error::other(format!("topic {topic} removed or resized"))));
                    }
                }
                r.declared = topics.len();
                return Ok(());
            }
            if replay.borrow().declared == 0 {
                return Err(refuse(Error::other("missing manifest")));
            }
            let indexed = replay.borrow_mut().n.index(&entry, at);
            indexed.map_err(refuse)
        },
    );
    let Replay { n, declared, refused } = replay.into_inner();
    match recovered {
        Ok(()) => {}
        Err(e @ JournalError::Replay { .. }) => {
            let mut out = Error::other(e.to_string());
            for kind in Kind::ALL {
                if refused.as_ref().is_some_and(|r| r.is(kind)) {
                    out = out.also(kind);
                }
            }
            return Err(out);
        }
        Err(e) => return Err(from_journal(e)),
    }
    if declared != n.topics.len() {
        let manifest = Entry {
            config: Some(n.cfg.clone()),
            ..Default::default()
        };
        j.append(&manifest).map_err(from_journal)?;
    }
    if !j.fenced() {
        // A 0.2.x journal: mark it so a 0.2.x binary refuses the directory from now on.
        let fence = Entry {
            fence: 1,
            ..Default::default()
        };
        j.append(&fence).map_err(from_journal)?;
    }
    Ok(())
}
