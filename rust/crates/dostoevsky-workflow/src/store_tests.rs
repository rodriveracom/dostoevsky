//! The tests of Go's workflow package that need no second process, and what the transitions' JSON is. The
//! conformance cases and the differential traces drive the store through the driver, kills included.

use super::*;
use dostoevsky_core::node::{Config, Node};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

/// The seam is the process's, its clock included: one test at a time uses a store.
static TURN: Mutex<()> = Mutex::new(());

fn turn() -> std::sync::MutexGuard<'static, ()> {
    TURN.lock().unwrap_or_else(|e| e.into_inner())
}

/// Makes a directory that was not there, so that what is removed at the end is this test's own.
fn own_scratch(stem: &str) -> PathBuf {
    for number in 0.. {
        let dir = std::env::temp_dir().join(format!("dostoevsky-store-{stem}-{}-{number}", std::process::id()));
        match std::fs::create_dir(&dir) {
            Ok(()) => return dir,
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(e) => panic!("{}: {e}", dir.display()),
        }
    }
    unreachable!()
}

fn activity(name: &str, attempts: i64) -> Step {
    Step {
        kind: "activity".into(),
        name: name.into(),
        attempts,
        backoff_millis: 0,
    }
}

/// Go's `setup`: a store with the definition `work`, version 1.
fn setup(dir: &Path) -> Store {
    let s = Store::open(dir).unwrap();
    s.register("work", 1, &[activity("send", 1)]).unwrap();
    s
}

fn files(dir: &Path, top: &Path, into: &mut Vec<(String, Vec<u8>)>) {
    let mut names: Vec<PathBuf> = std::fs::read_dir(dir).unwrap().map(|e| e.unwrap().path()).collect();
    names.sort();
    for path in names {
        if path.is_dir() {
            files(&path, top, into);
        } else {
            let name = path.strip_prefix(top).unwrap().to_str().unwrap().to_string();
            into.push((name, std::fs::read(&path).unwrap()));
        }
    }
}

fn workflow_config() -> Config {
    let mut nodes = Slice::default();
    nodes.set(vec!["workflow".to_string()]);
    Config {
        node: "workflow".into(),
        nodes,
        topics: Some(vec![(TOPIC.to_string(), 1)]),
    }
}

/// Go's `TestFailedReplayLeavesTheOlderFormat`: a frame-valid directory whose content does not replay keeps its
/// older format.
#[test]
fn a_failed_replay_leaves_the_older_format() {
    let _turn = turn();
    let dir = own_scratch("older");
    let cfg = workflow_config();
    let n = Node::open_segmented(&dir, &cfg).unwrap();
    let message = Message {
        key: String::new(),
        value: Some(b"not a transition".to_vec()),
        id: String::new(),
    };
    n.publish(&Context::background(), TOPIC, message).unwrap();
    n.close().unwrap();
    let before = std::fs::read(dir.join("journal.v1")).unwrap();
    let refused = Store::open(&dir).expect_err("a directory that does not replay was opened");
    assert_eq!(
        refused.to_string(),
        "workflow transition 0: invalid character 'o' in literal null (expecting 'u')"
    );
    assert_eq!(std::fs::read(dir.join("journal.v1")).unwrap(), before);
    assert!(!dir.join("WORKFLOW-ID").exists());
    Node::open_segmented(&dir, &cfg)
        .expect("the previous opener reads the directory")
        .close()
        .unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Go's `TestInterruptedWorkflowInitializationCanBeStartedAgain`: a new workflow directory stopped before or
/// during its format marker opens again.
#[test]
fn an_interrupted_initialization_can_be_started_again() {
    let _turn = turn();
    for keep in [0, 5] {
        let dir = own_scratch("interrupted");
        Store::open(&dir).unwrap().close().unwrap();
        // Back to the state before the marker was complete: no identity yet, and the beginning of the marker.
        std::fs::remove_file(dir.join("WORKFLOW-ID")).unwrap();
        std::fs::write(dir.join("journal.v1"), &b"DOSTOEVSKY-SEGMENTED-01\n"[..keep]).unwrap();
        let s = Store::open(&dir).unwrap_or_else(|e| panic!("{keep} bytes: {e}"));
        s.close().unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
    }
}

/// Go's `TestWorkflowOpensEveryAbandonedShape`: the other shapes a stopped initialization leaves.
#[test]
fn every_abandoned_shape_opens() {
    let _turn = turn();
    const FIRST: &str = "seg-0000000000000001.log";
    for shape in ["no range file", "empty", "staging only"] {
        let dir = own_scratch("abandoned");
        Store::open(&dir).unwrap().close().unwrap();
        std::fs::remove_file(dir.join("WORKFLOW-ID")).unwrap();
        std::fs::write(dir.join("journal.v1"), b"").unwrap();
        let segments = dir.join("segments");
        std::fs::remove_file(segments.join("RANGE")).unwrap();
        match shape {
            "empty" => std::fs::remove_file(segments.join(FIRST)).unwrap(),
            "staging only" => std::fs::rename(segments.join(FIRST), segments.join("seg-0000000000000001.tmp")).unwrap(),
            _ => {}
        }
        let s = Store::open(&dir).unwrap_or_else(|e| panic!("{shape}: {e}"));
        s.close().unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
    }
}

/// Go's `TestEveryWorkflowCommitPoint`: each point fails the operation, and after reopening the operation is there
/// only when the point lies after the witness was replaced.
#[test]
fn every_commit_point_fails_the_operation() {
    let _turn = turn();
    for (point, present) in [
        ("workflow.before_append", false),
        ("workflow.mid_append", false),
        ("workflow.after_segment_sync_before_witness", false),
        ("workflow.after_witness_before_reply", true),
    ] {
        let dir = own_scratch("points");
        let s = Store::open(&dir).unwrap();
        seam::arm(point, false, 0).unwrap();
        let refused = s.register("work", 1, &[activity("send", 1)]);
        assert!(seam::disarm(), "{point} was not reached ({refused:?})");
        let said = refused.expect_err("the point fails the operation").to_string();
        assert!(said.ends_with(&format!("injected failure at {point}")), "{said}");
        // The store has stopped: a request that writes nothing is refused with the same failure.
        assert_eq!(s.history("run", 0, 1).unwrap_err().to_string(), said);
        let _ = s.close();
        let s = Store::open(&dir).unwrap();
        let started = s.start_once("run", "work", 1, "q", b"0", &[]);
        assert_eq!(started.is_ok(), present, "{point}: {started:?}");
        s.close().unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
    }
}

/// Go's `TestMidAppendWritesNothingOnASkippedPass`: the first commit succeeds and survives, the second is cut off.
#[test]
fn a_skipped_pass_of_the_mid_append_point_writes_nothing() {
    let _turn = turn();
    let dir = own_scratch("skipped");
    let s = Store::open(&dir).unwrap();
    seam::arm("workflow.mid_append", false, 1).unwrap();
    s.register("work", 1, &[activity("send", 1)]).expect("the skipped pass");
    assert!(s.start_once("run", "work", 1, "q", b"0", &[]).is_err());
    assert!(seam::disarm(), "the point was not reached");
    let _ = s.close();
    let s = Store::open(&dir).unwrap();
    assert_eq!(s.start_once("run", "work", 1, "q", b"0", &[]), Ok(true));
    s.close().unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Go's `TestWithFixedInputsTwoRunsStoreTheSameBytes`.
#[test]
fn with_fixed_inputs_two_runs_store_the_same_bytes() {
    let _turn = turn();
    let run = || {
        seam::fix(1_700_000_000_000_000_000, 1_000_000, 42);
        let dir = own_scratch("fixed");
        let s = Store::open(&dir).unwrap();
        s.register("work", 1, &[activity("send", 2)]).unwrap();
        let attrs = [("b".to_string(), "2".to_string()), ("a".to_string(), "1".to_string())];
        s.start_once("run", "work", 1, "q", b"0", &attrs).unwrap();
        let task = s.poll("q", 60_000).unwrap().expect("a task");
        s.finish("run", &task.token, Some(b"1"), b"").unwrap();
        s.close().unwrap();
        seam::restore();
        let mut found = Vec::new();
        files(&dir, &dir, &mut found);
        std::fs::remove_dir_all(&dir).unwrap();
        (found, task.token)
    };
    let (first, token) = run();
    let (second, again) = run();
    assert_eq!(token, again);
    assert_eq!(
        first.len(),
        5,
        "the journal, its lock, the identity, RANGE and one segment"
    );
    assert!(first == second, "two runs with the same inputs stored other bytes");
}

/// Go's `TestFenceAfterUncertainWrite`.
#[test]
fn a_failed_write_stops_the_store_until_it_is_opened_again() {
    let _turn = turn();
    let dir = own_scratch("fence");
    let s = setup(&dir);
    *s.shared.append_group.lock().unwrap() = Some(Box::new(|_, _, _| Err(Error::other("uncertain sync"))));
    let made = s.start_once("r", "work", 1, "q", b"0", &[]);
    assert_eq!(made.unwrap_err().to_string(), "uncertain sync");
    assert_eq!(s.history("r", 0, 10).unwrap_err().to_string(), "uncertain sync");
    let _ = s.close();
    assert_eq!(s.history("r", 0, 10).unwrap_err().code(), "closed");
    let s = setup(&dir);
    assert_eq!(s.start_once("r", "work", 1, "q", b"0", &[]), Ok(true));
    s.close().unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Holds the owner inside its first append until `release` is called, and counts what each append is given.
fn held(s: &Store) -> (mpsc::Receiver<()>, mpsc::Sender<()>, Arc<Mutex<Vec<usize>>>) {
    let (entered, has_entered) = mpsc::channel();
    let (release, released) = mpsc::channel::<()>();
    let sizes = Arc::new(Mutex::new(Vec::new()));
    let (seen, first) = (sizes.clone(), AtomicUsize::new(0));
    *s.shared.append_group.lock().unwrap() = Some(Box::new(move |node, ctx, items| {
        if first.fetch_add(1, Ordering::SeqCst) == 0 {
            entered.send(()).unwrap();
            let _ = released.recv();
        }
        seen.lock().unwrap().push(items.len());
        node.publish_batch(ctx, items)
    }));
    (has_entered, release, sizes)
}

fn waiting_commands(s: &Store, want: usize) {
    let until = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while s.shared.lock().calls.len() < want && std::time::Instant::now() < until {
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    assert_eq!(s.shared.lock().calls.len(), want);
}

/// Go's `TestGroupedConflicts`: commands that wait while the owner writes are taken as one group, appended as one
/// write, and each sees what the ones before it in the group did.
#[test]
fn commands_that_wait_are_written_as_one_group() {
    let _turn = turn();
    let dir = own_scratch("group");
    let s = Arc::new(setup(&dir));
    // Hold the writer inside an earlier sync so all four commands enter one group.
    let (entered, release, sizes) = held(&s);
    let mut threads = Vec::new();
    let first = s.clone();
    threads.push(std::thread::spawn(move || {
        first.start_once("race", "work", 1, "q", b"0", &[]).unwrap();
        None
    }));
    entered.recv().unwrap();
    for i in 0..2 {
        let poller = s.clone();
        threads.push(std::thread::spawn(move || Some(poller.poll("q", 3_600_000).unwrap())));
        let starter = s.clone();
        threads.push(std::thread::spawn(move || {
            starter
                .start_once(&i.to_string(), "work", 1, "other", b"0", &[])
                .unwrap();
            None
        }));
    }
    waiting_commands(&s, 4);
    release.send(()).unwrap();
    let tasks: Vec<Option<Task>> = threads.into_iter().filter_map(|t| t.join().unwrap()).collect();
    assert_eq!(
        *sizes.lock().unwrap(),
        [1, 3],
        "one start, then two starts and one lease"
    );
    assert_eq!(
        tasks.iter().flatten().count(),
        1,
        "one poll leases the run, the other finds none: {tasks:?}"
    );
    s.close().unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Go's `TestGroupedPayloadBudget`: a group stops growing before it is more than one write may hold.
#[test]
fn a_group_keeps_to_its_payload_budget() {
    let _turn = turn();
    let dir = own_scratch("budget");
    let s = Arc::new(setup(&dir));
    let (entered, release, sizes) = held(&s);
    let mut payload = vec![b'x'; (185 << 10) + 2];
    payload[0] = b'"';
    *payload.last_mut().unwrap() = b'"';
    let add = |i: usize| {
        let (s, payload) = (s.clone(), payload.clone());
        std::thread::spawn(move || {
            assert_eq!(
                s.start_once(&i.to_string(), "work", 1, "q", &payload, &[]),
                Ok(true),
                "start {i}"
            );
        })
    };
    let mut threads = vec![add(0)];
    entered.recv().unwrap();
    threads.extend((1..=32).map(add));
    waiting_commands(&s, WAITING);
    release.send(()).unwrap();
    for t in threads {
        t.join().unwrap();
    }
    let sizes = sizes.lock().unwrap().clone();
    assert_eq!(sizes.iter().sum::<usize>(), 33);
    // A transition here is about a quarter of a megabyte, and a group is closed once it holds three megabytes.
    assert!(sizes.iter().all(|n| *n <= 13), "{sizes:?}");
    assert!(sizes.iter().any(|n| *n > 1), "{sizes:?}");
    s.close().unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Go's `TestSignalReplay`: a run that waits, is signalled and goes on reads the same from the log.
#[test]
fn signals_replay() {
    let _turn = turn();
    let dir = own_scratch("signal");
    let s = Store::open(&dir).unwrap();
    let wait = Step {
        kind: "signal".into(),
        name: "approve".into(),
        ..Step::default()
    };
    s.register("work", 1, &[wait, activity("ship", 1)]).unwrap();
    s.start_once("r", "work", 1, "q", b"null", &[]).unwrap();
    assert_eq!(s.poll("q", 1000), Ok(None));
    assert_eq!(s.signal("r", 1, "approve", b"1").unwrap_err().code(), "conflict");
    assert_eq!(s.signal("none", 0, "approve", b"1").unwrap_err().code(), "missing");
    s.signal("r", 0, "approve", br#"{"by":"me"}"#).unwrap();
    assert_eq!(s.signal("r", 0, "approve", b"1").unwrap_err().code(), "conflict");
    let before = s.history("r", 0, 100).unwrap();
    s.close().unwrap();
    let s = Store::open(&dir).unwrap();
    assert_eq!(s.history("r", 0, 100).unwrap(), before);
    let kinds: Vec<&str> = before.iter().map(|e| e.kind.as_str()).collect();
    assert_eq!(
        kinds,
        [
            "WorkflowStarted",
            "SignalWaiting",
            "SignalReceived",
            "ActivityScheduled"
        ]
    );
    let task = s.poll("q", 1000).unwrap().expect("the activity after the signal");
    assert_eq!((task.step, task.input.as_slice()), (1, &br#"{"by":"me"}"#[..]));
    s.close().unwrap();
    assert_eq!(s.close(), Ok(()), "closing again gives what closing gave");
    assert_eq!(s.poll("q", 1000).unwrap_err().code(), "closed");
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A transition is written as Go's `json.Marshal` writes its struct, and read as `json.Unmarshal` reads it.
#[test]
fn a_transition_is_go_s_json() {
    let _turn = turn();
    let mut steps = Slice::default();
    steps.set(vec![
        activity("<send>", 2),
        Step {
            kind: "signal".into(),
            name: "ok".into(),
            ..Step::default()
        },
    ]);
    let register = Transition {
        format: 2,
        kind: "register".into(),
        at: 5,
        definition: Definition {
            name: "w".into(),
            version: 1,
        },
        steps,
        ..Transition::default()
    };
    let text = concat!(
        r#"{"Format":2,"Kind":"register","At":5,"Run":"","Queue":"","Token":"","Definition":{"Name":"w","Version":1},"#,
        r#""Steps":[{"Kind":"activity","Name":"\u003csend\u003e","Attempts":2,"BackoffMillis":0},"#,
        r#"{"Kind":"signal","Name":"ok","Attempts":0,"BackoffMillis":0}],"Data":null,"Attrs":null,"Due":0}"#
    );
    assert_eq!(String::from_utf8(register.marshal()).unwrap(), text);
    assert_eq!(Transition::unmarshal(text.as_bytes()).unwrap(), register);
    assert_eq!(register.format_version(), 2);

    let mut data = Slice::default();
    data.set(b"[1]".to_vec());
    let signal = Transition {
        signal_name: "ok".into(),
        signal_step: 1,
        format: 2,
        kind: "signal".into(),
        run: "r".into(),
        data,
        attrs: Some(Vec::new()),
        ..Transition::default()
    };
    let text = concat!(
        r#"{"SignalName":"ok","SignalStep":1,"Format":2,"Kind":"signal","At":0,"Run":"r","Queue":"","Token":"","#,
        r#""Definition":{"Name":"","Version":0},"Steps":null,"Data":"WzFd","Attrs":{},"Due":0}"#
    );
    assert_eq!(String::from_utf8(signal.marshal()).unwrap(), text);
    assert_eq!(Transition::unmarshal(text.as_bytes()).unwrap(), signal);
    // Names are matched without regard to case, a name that is not known is passed over, and what is absent
    // is zero.
    let loose = Transition::unmarshal(br#"{"KIND":"start","run":"r","other":[1],"attrs":{"b":"2","a":"1"}}"#).unwrap();
    assert_eq!((loose.kind.as_str(), loose.run.as_str()), ("start", "r"));
    assert_eq!(loose.attrs.as_deref().map(<[_]>::len), Some(2));
    assert_eq!(
        Transition::unmarshal(br#"{"At":"soon"}"#).unwrap_err(),
        "json: cannot unmarshal string into Go struct field transition.At of type int64"
    );
}

/// A lease longer than Go's `time.Duration` holds is refused before anything is written, and the store goes on
/// answering.
#[test]
fn a_lease_outside_go_s_range_is_refused_and_the_store_goes_on() {
    let _turn = turn();
    let dir = own_scratch("lease");
    let s = setup(&dir);
    assert_eq!(s.start_once("r", "work", 1, "q", b"0", &[]), Ok(true));
    let before = s.history("r", 0, 100).unwrap();
    for lease in [i64::MAX, MAX_LEASE_MILLIS + 1, 0, -1, i64::MIN] {
        assert_eq!(s.poll("q", lease).unwrap_err().code(), "invalid", "a lease of {lease}");
    }
    assert_eq!(
        s.history("r", 0, 100).unwrap(),
        before,
        "a refused poll wrote something"
    );
    let task = s
        .poll("q", MAX_LEASE_MILLIS)
        .unwrap()
        .expect("the longest lease Go can ask for");
    assert_eq!(task.run, "r");
    assert_eq!(s.poll("q", 1000), Ok(None), "the activity is leased");
    s.finish("r", &task.token, Some(b"1"), b"").unwrap();
    s.close().unwrap();
    // What was written replays.
    let s = Store::open(&dir).unwrap();
    let kinds: Vec<String> = s.history("r", 0, 100).unwrap().into_iter().map(|e| e.kind).collect();
    assert_eq!(kinds.last().map(String::as_str), Some("WorkflowCompleted"));
    s.close().unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Go's attributes are a map. Pairs that repeat a key mean what the map would hold, the last value, in what is
/// compared and in what is written, so that the store answers the same before and after it is opened again.
#[test]
fn attributes_that_repeat_a_key_are_a_map_s_before_and_after_reopening() {
    let _turn = turn();
    let dir = own_scratch("attrs");
    let pair = |k: &str, v: &str| (k.to_string(), v.to_string());
    let repeated = [pair("k", "first"), pair("j", "1"), pair("k", "second")];
    let as_map = [pair("j", "1"), pair("k", "second")];
    let s = setup(&dir);
    assert_eq!(s.start_once("r", "work", 1, "q", b"0", &repeated), Ok(true));
    let answers = |s: &Store| {
        assert_eq!(s.start_once("r", "work", 1, "q", b"0", &repeated), Ok(false));
        assert_eq!(s.start_once("r", "work", 1, "q", b"0", &as_map), Ok(false));
        for other in [&[pair("j", "1"), pair("k", "first")][..], &[pair("k", "second")][..]] {
            let refused = s.start_once("r", "work", 1, "q", b"0", other).unwrap_err();
            assert_eq!(refused.code(), "start_conflict");
        }
        let history = s.history("r", 0, 100).unwrap();
        let updated: Vec<&Event> = history.iter().filter(|e| e.kind == "AttributesUpdated").collect();
        assert_eq!(updated.len(), 1);
        assert_eq!(updated[0].data, br#"{"j":"1","k":"second"}"#);
        history
    };
    let before = answers(&s);
    s.close().unwrap();
    let s = Store::open(&dir).unwrap();
    assert_eq!(answers(&s), before);
    s.close().unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Go's `TestActivityConformance`, the scenario `competing-workers`: of 32 workers that poll one queue at once
/// for the one run that is due, exactly one is given it.
#[test]
fn of_workers_that_poll_together_one_is_given_the_run() {
    let _turn = turn();
    let dir = own_scratch("workers");
    let s = Arc::new(Store::open(&dir).unwrap());
    s.register("work", 1, &[activity("send", 0)]).unwrap();
    assert_eq!(s.start_once("run", "work", 1, "q", b"{ }", &[]), Ok(true));
    let begin = Arc::new(std::sync::Barrier::new(32));
    let workers: Vec<_> = (0..32)
        .map(|_| {
            let (s, begin) = (s.clone(), begin.clone());
            std::thread::spawn(move || {
                begin.wait();
                s.poll("q", 60_000).unwrap()
            })
        })
        .collect();
    let given: Vec<Task> = workers.into_iter().filter_map(|w| w.join().unwrap()).collect();
    assert_eq!(given.len(), 1, "{given:?}");
    assert_eq!(given[0].input, b"{ }");
    s.close().unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Go's `TestWorkflowGroupCrashImages`: the last write of a store is damaged in its last byte, or cut short by
/// it. When the marker still says what it said before that write and the one before it, the two are not
/// committed: the store opens, both are gone whole, and what was there before them is kept. When the marker
/// covers them, the store is refused and the damaged file is left as it was found.
#[test]
fn a_damaged_last_write_is_dropped_whole_or_refused_with_its_bytes_kept() {
    let _turn = turn();
    for committed in [false, true] {
        for short in [false, true] {
            let dir = own_scratch("images");
            let s = setup(&dir);
            assert_eq!(s.start_once("prior", "work", 1, "q", b"0", &[]), Ok(true));
            let marker = dir.join("journal.v1");
            let old = std::fs::read(&marker).unwrap();
            for id in ["one", "two"] {
                assert_eq!(s.start_once(id, "work", 1, "q", b"0", &[]), Ok(true));
            }
            s.close().unwrap();
            let mut segments = Vec::new();
            files(&dir.join("segments"), &dir, &mut segments);
            segments.retain(|(name, _)| name.starts_with("segments/seg-") && name.ends_with(".log"));
            assert_eq!(segments.len(), 1, "committed={committed} short={short}");
            let (name, mut bytes) = segments.remove(0);
            if short {
                bytes.pop();
            } else {
                *bytes.last_mut().unwrap() ^= 1;
            }
            std::fs::write(dir.join(&name), &bytes).unwrap();
            if !committed {
                std::fs::write(&marker, &old).unwrap();
            }
            let opened = Store::open(&dir);
            if committed {
                if let Ok(s) = opened {
                    let _ = s.close();
                    panic!("short={short}: damaged committed bytes were accepted");
                }
                assert_eq!(std::fs::read(dir.join(&name)).unwrap(), bytes, "short={short}");
            } else {
                let s = opened.unwrap_or_else(|e| panic!("short={short}: {e}"));
                for id in ["prior", "one", "two"] {
                    let made = s.start_once(id, "work", 1, "q", b"0", &[]);
                    assert_eq!(made, Ok(id != "prior"), "short={short}: {id}");
                }
                s.close().unwrap();
            }
            std::fs::remove_dir_all(&dir).unwrap();
        }
    }
}

/// A caller whose answer sender goes while the store is open is not answered: it waits, whatever else the owner
/// does meanwhile, and is told that the store is closed only once a close has stopped the owner. That is the wait
/// a caller is left in when the owner's loop unwinds, here without a panic: the test takes the caller's command
/// out of the queue and drops it, sender and all. After a probe of the gate's.
#[test]
fn a_caller_whose_sender_went_waits_for_a_close() {
    let _turn = turn();
    let dir = own_scratch("disconnect");
    let s = Arc::new(setup(&dir));
    let (entered, release, _sizes) = held(&s);
    let a = s.clone();
    let first = std::thread::spawn(move || a.start_once("a", "work", 1, "q", b"0", &[]));
    entered.recv().unwrap();
    let b = s.clone();
    let (told, tells) = mpsc::channel();
    let second = std::thread::spawn(move || {
        let answer = b.shared.call(Some(Box::new(|_| Ok(()))));
        told.send(answer).unwrap();
    });
    waiting_commands(&s, 1);
    let taken = s.shared.lock().calls.pop_front();
    drop(taken.expect("the second command waits"));
    let early = tells.recv_timeout(std::time::Duration::from_secs(1));
    assert!(
        early.is_err(),
        "answered while the owner was busy and the store open: {early:?}"
    );
    release.send(()).unwrap();
    assert_eq!(first.join().unwrap(), Ok(true));
    // Other commands wake the caller, which must go on waiting.
    for _ in 0..50 {
        s.history("a", 0, 10).unwrap();
    }
    let early = tells.recv_timeout(std::time::Duration::from_secs(1));
    assert!(early.is_err(), "answered while the store was open: {early:?}");
    s.close().unwrap();
    let answered = tells.recv_timeout(std::time::Duration::from_secs(10));
    let answered = answered.expect("a close did not release the caller");
    assert_eq!(answered.unwrap_err().code(), "closed");
    second.join().unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Set in the second process of the test below, to make the owner's loop itself panic.
static THE_LOOP_PANICS: AtomicBool = AtomicBool::new(false);

/// Called by the owner's loop on each pass, outside a command and an append, while it holds the senders of the
/// group it has taken.
pub(super) fn the_loop_may_panic() {
    if THE_LOOP_PANICS.load(Ordering::SeqCst) {
        panic!("the owner's loop panics");
    }
}

/// Held by the owner's loop from before it takes a command. When the loop unwinds, this is dropped after the
/// senders of the group, and keeps the owner from the exit for a while: a caller that takes its dropped sender for
/// an answer has that long to show it, and does not have to win a race with the end of the process.
pub(super) struct Lingers;

impl Drop for Lingers {
    fn drop(&mut self) {
        if std::thread::panicking() {
            std::thread::sleep(std::time::Duration::from_millis(200));
        }
    }
}

/// A panic in the owner ends the process with Go's status for a panic, and no caller receives anything: not the
/// one whose command panicked or whose transition was being appended, and not one that asks at the same time.
/// The store is used in a second process, which is this test run again, and each kind of panic is made several
/// times over, because a caller that ran on did so only now and then.
///
/// The third kind is a panic of the loop's own, outside a command and an append. It unwinds the loop, which drops
/// the senders of the callers it has taken, and is caught where the owner's thread began. Those callers find
/// their channel disconnected and must go on waiting, for the end of the process. [`Lingers`] holds the owner back
/// between the two, so a caller that returned instead ends the process first, with its own status.
#[test]
fn a_panic_in_the_owner_ends_the_process() {
    const INSIDE: &str = "DOSTOEVSKY_STORE_OWNER_PANICS_IN";
    const KIND: &str = "DOSTOEVSKY_STORE_OWNER_PANICS_BY";
    if let Some(dir) = std::env::var_os(INSIDE) {
        let s = std::sync::Arc::new(setup(Path::new(&dir)));
        // A second caller, which asks without a pause. Before the panic it is answered; an error is an answer
        // it should never have had.
        let other = s.clone();
        std::thread::spawn(move || loop {
            if other.call(|_| Ok(())).is_err() {
                std::process::exit(8);
            }
        });
        let answered = match std::env::var(KIND).unwrap().as_str() {
            "command" => s.call(|_| -> Result<()> { panic!("a command panics") }).is_ok(),
            "append" => {
                *s.shared.append_group.lock().unwrap() = Some(Box::new(|_, _, _| panic!("the append panics")));
                s.start_once("r", "work", 1, "q", b"0", &[]).is_ok()
            }
            "loop" => {
                THE_LOOP_PANICS.store(true, Ordering::SeqCst);
                s.call(|_| Ok(())).is_ok()
            }
            other => panic!("no such kind: {other}"),
        };
        // Not reached: the process has ended. A status of its own tells an answer apart.
        std::process::exit(if answered { 7 } else { 6 });
    }
    let _turn = turn();
    for kind in ["command", "append", "loop"] {
        for run in 0..10 {
            let dir = own_scratch("panic");
            let mut child = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "store::tests::a_panic_in_the_owner_ends_the_process",
                    "--test-threads=1",
                ])
                .env(INSIDE, &dir)
                .env(KIND, kind)
                .stdin(std::process::Stdio::null())
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .spawn()
                .unwrap();
            let until = std::time::Instant::now() + std::time::Duration::from_secs(60);
            let status = loop {
                if let Some(status) = child.try_wait().unwrap() {
                    break status;
                }
                if std::time::Instant::now() > until {
                    child.kill().unwrap();
                    child.wait().unwrap();
                    panic!("{kind}, run {run}: the process went on after its owner panicked");
                }
                std::thread::sleep(std::time::Duration::from_millis(1));
            };
            assert_eq!(status.code(), Some(2), "{kind}, run {run}");
            // The process ended without closing: the store it left opens.
            Store::open(&dir).unwrap().close().unwrap();
            std::fs::remove_dir_all(&dir).unwrap();
        }
    }
}
