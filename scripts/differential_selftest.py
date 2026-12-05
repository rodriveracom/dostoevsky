#!/usr/bin/env python3
"""Checks that scripts/differential.py reports what it must: run it against stand-in drivers whose replies are known.

    python3 scripts/differential_selftest.py

Standard library only. Each case names the reply bytes two stand-in drivers give and the exit status the runner must
end with: 0 the same, 1 different, 2 anything else. A stand-in driver answers every request line with its next reply.
"""
import json
import os
import stat
import subprocess
import sys
import tempfile

RUNNER = os.path.join(os.path.dirname(os.path.abspath(__file__)), "differential.py")
DRIVER = """#!/usr/bin/env python3
import sys, time
replies = %r
status = 0
for line in sys.stdin.buffer:
    reply = replies.pop(0) if replies else b'{"ok":true}\\n'
    if reply == b"HANG":
        time.sleep(600)
    if reply == b"EXIT":
        sys.stderr.write("stand-in: giving up" + chr(10))
        sys.exit(1)
    if reply.startswith(b"LATE"):
        status, reply = 3, reply[4:]  # answers, and exits with status 3 at the end of input
    if reply.startswith(b"KILL"):
        import os, signal
        sys.stderr.buffer.write(reply[4:])  # what a killed engine leaves: its kill line, or nothing
        sys.stderr.flush()
        os.kill(os.getpid(), signal.SIGKILL)
    if reply == b"DEAF":
        time.sleep(600)  # stops reading: the rest of the input fills the pipe
    sys.stdout.buffer.write(reply)
    sys.stdout.buffer.flush()
sys.exit(status)
"""
FIXED = b'{"ok":true}\n'  # the reply to fix_inputs, which the runner sends first
ONE = {"about": "one request", "formats": ["legacy"], "requests": [{"op": "close"}]}

UNFIXED = {"about": "the stand-in refuses fix_inputs", "formats": ["legacy"], "requests": [{"op": "close"}], "unfixed": True}
LOOSE = {"about": "a refusal", "formats": ["legacy"], "requests": [{"op": "retain", "refuses": True}]}
BIG = {"about": "more than a pipe holds", "formats": ["legacy"], "requests": [{"op": "publish", "value": "v" * 3000000}]}

DIES = {"about": "a kill", "formats": ["legacy"], "requests": [{"op": "arm"}, {"op": "publish", "dies": True}, {"op": "close"}]}
OK = b'{"ok":true}\n'
KILLED = b"KILLseam: killing at journal.sync, pass 0\n"

# name, trace, first driver's replies, second driver's replies, the status the runner must end with
CASES = [
    ("identical replies", ONE, [b'{"ok":true,"result":{"a":1}}\n'], [b'{"ok":true,"result":{"a":1}}\n'], 0),
    ("only the message text differs", ONE, [b'{"ok":false,"error":"invalid","message":"one"}\n'], [b'{"ok":false,"error":"invalid","message":"two \\" }"}\n'], 0),
    ("the message text differs and a result follows it", ONE, [b'{"ok":false,"error":"x","message":"one","result":{"size":1}}\n'], [b'{"ok":false,"error":"x","message":"2","result":{"size":1}}\n'], 0),
    ("the error code differs", ONE, [b'{"ok":false,"error":"invalid","message":"m"}\n'], [b'{"ok":false,"error":"limit","message":"m"}\n'], 1),
    ("true against 1", ONE, [b'{"ok":true,"result":{"reached":true}}\n'], [b'{"ok":true,"result":{"reached":1}}\n'], 1),
    ("1 against 1.0", ONE, [b'{"ok":true,"result":{"n":1}}\n'], [b'{"ok":true,"result":{"n":1.0}}\n'], 1),
    ("the order of members", ONE, [b'{"ok":true,"result":{"a":1,"b":2}}\n'], [b'{"ok":true,"result":{"b":2,"a":1}}\n'], 1),
    ("the escaping of a string", ONE, [b'{"ok":true,"result":{"a":"<"}}\n'], [b'{"ok":true,"result":{"a":"\\u003c"}}\n'], 1),
    ("a member given twice", ONE, [b'{"ok":true,"result":{"a":1}}\n'], [b'{"ok":true,"result":{"a":2,"a":1}}\n'], 1),
    ("white space between tokens", ONE, [b'{"ok":true}\n'], [b'{"ok": true}\n'], 1),
    ("a message that is not a string", ONE, [b'{"ok":false,"error":"x","message":"m"}\n'], [b'{"ok":false,"error":"x","message":7}\n'], 1),
    ("a message inside the result is not masked", ONE, [b'{"ok":true,"result":{"message":"a"}}\n'], [b'{"ok":true,"result":{"message":"b"}}\n'], 1),
    ("the result after a masked message differs", ONE, [b'{"ok":false,"error":"x","message":"m","result":{"size":1}}\n'], [b'{"ok":false,"error":"x","message":"m","result":{"size":2}}\n'], 1),
    ("a driver that never answers", ONE, [b'{"ok":true}\n'], [b"HANG"], 2),
    ("a driver that stops", ONE, [b'{"ok":true}\n'], [b"EXIT"], 2),
    ("a refusal that may differ in code", LOOSE, [b'{"ok":false,"error":"invalid","message":"a"}\n'], [b'{"ok":false,"error":"limit"}\n'], 0),
    ("such a request accepted by one driver", LOOSE, [b'{"ok":false,"error":"invalid"}\n'], [b'{"ok":true}\n'], 2),
    ("such a request answered without ok", LOOSE, [b'{"ok":false,"error":"invalid"}\n'], [b'{"error":"invalid"}\n'], 2),
    ("such a request answered with ok null", LOOSE, [b'{"ok":false,"error":"invalid"}\n'], [b'{"ok":null,"error":"invalid"}\n'], 2),
    ("such a request refused without an error code", LOOSE, [b'{"ok":false,"error":"invalid"}\n'], [b'{"ok":false}\n'], 2),
    ("such a request refused with an empty error code", LOOSE, [b'{"ok":false,"error":"invalid"}\n'], [b'{"ok":false,"error":""}\n'], 2),
    ("a reply that is not an object where one is needed", LOOSE, [b'{"ok":false,"error":"invalid"}\n'], [b'[]\n'], 2),
    ("a driver that stops reading its input", BIG, [b"DEAF"], [b"DEAF"], 2),
    ("streams: a driver that stops reading its input", {"about": "x", "streams": [{"about": "s", "input": "{}\n" + " " * 4000000}]}, [b"DEAF"], [b"DEAF"], 2),
    ("bytes that answer no request", ONE, [b'{"ok":true}\n'], [b'{"ok":true}\n{"ok":true}\n'], 2),
    ("a nonzero exit after every reply", ONE, [b'{"ok":true}\n'], [b'LATE{"ok":true}\n'], 2),
    ("fix_inputs refused", UNFIXED, [], [], 2),
    ("fix_inputs answered without ok", UNFIXED, [b'{"result":{}}\n'], [b'{"result":{}}\n'], 2),
    ("only as a number", {"about": "x", "formats": ["legacy"], "requests": [{"op": "close", "only": 7}]}, [], [], 2),
    ("refuses as text", {"about": "x", "formats": ["legacy"], "requests": [{"op": "close", "refuses": "yes"}]}, [], [], 2),
    ("a value that is not text", {"about": "x", "formats": ["legacy"], "requests": [{"op": "publish", "value": 7}]}, [], [], 2),
    ("items that are not objects", {"about": "x", "formats": ["legacy"], "requests": [{"op": "publish_batch", "items": [7]}]}, [], [], 2),
    ("formats as text", {"about": "x", "formats": "legacy", "requests": [{"op": "close"}]}, [], [], 2),
    ("a format given twice", {"about": "x", "formats": ["legacy", "legacy"], "requests": [{"op": "close"}]}, [], [], 2),
    ("about that is not text", {"about": 7, "formats": ["legacy"], "requests": [{"op": "close"}]}, [], [], 2),
    ("a trace that is a list", [], [], [], 2),
    ("streams: input that is not text", {"about": "x", "streams": [{"about": "s", "input": 7}]}, [], [], 2),
    ("streams: a negative count", {"about": "x", "streams": [{"about": "s", "input": "", "replies_before_end": -1}]}, [], [], 2),
    ("a format with no request", {"about": "x", "formats": ["legacy", "segmented"], "requests": [{"op": "close", "only": "legacy"}]}, [], [], 2),
    ("a request both drivers die at, and go on after", DIES, [OK, KILLED], [OK, KILLED], 0),
    ("kill lines that name different passes", DIES, [OK, KILLED], [OK, b"KILLseam: killing at journal.sync, pass 1\n"], 1),
    ("a driver that answers where it was to die", DIES, [OK, KILLED], [OK, OK], 2),
    ("a driver killed without a kill line", DIES, [OK, KILLED], [OK, b"KILL"], 2),
    ("a driver killed after other words", DIES, [OK, KILLED], [OK, b"KILLseam: killing at journal.sync, pass 0\nand more\n"], 2),
    ("a driver that exits where it was to die", DIES, [OK, KILLED], [OK, b"EXIT"], 2),
    ("dies as text", {"about": "x", "formats": ["legacy"], "requests": [{"op": "close", "dies": "yes"}]}, [], [], 2),
    ("no requests", {"about": "x", "formats": ["legacy"], "requests": []}, [], [], 2),
    ("a directory below, and a destination beside it", {"about": "x", "formats": ["legacy"], "below": "work", "requests": [{"op": "backup", "dest": "../copy"}]}, [OK], [OK], 0),
    ("a destination outside without a directory below", {"about": "x", "formats": ["legacy"], "requests": [{"op": "backup", "dest": "../copy"}]}, [OK], [OK], 2),
    ("a destination outside despite a directory below", {"about": "x", "formats": ["legacy"], "below": "work", "requests": [{"op": "backup", "dest": "../../copy"}]}, [OK], [OK], 2),
    ("below as a path", {"about": "x", "formats": ["legacy"], "below": "a/b", "requests": [{"op": "close"}]}, [OK], [OK], 2),
    ("below as the parent", {"about": "x", "formats": ["legacy"], "below": "..", "requests": [{"op": "close"}]}, [OK], [OK], 2),
    ("below that is not text", {"about": "x", "formats": ["legacy"], "below": 7, "requests": [{"op": "close"}]}, [OK], [OK], 2),
    ("no formats", {"about": "x", "formats": [], "requests": [{"op": "close"}]}, [], [], 2),
    ("the workflow format, an input as text, as bytes and by size", {"about": "x", "formats": ["workflow"], "requests": [{"op": "wf_start_once", "input": "0"}, {"op": "wf_finish", "failure": {"base64": "/w=="}}, {"op": "wf_start_once", "input_size": 9}]}, [OK, OK, OK], [OK, OK, OK], 0),
    ("an input that is a number", {"about": "x", "formats": ["workflow"], "requests": [{"op": "wf_start_once", "input": 7}]}, [], [], 2),
    ("a failure whose bytes are not text", {"about": "x", "formats": ["workflow"], "requests": [{"op": "wf_finish", "failure": {"base64": 7}}]}, [], [], 2),
    ("an input size beside an input", {"about": "x", "formats": ["workflow"], "requests": [{"op": "wf_start_once", "input": "0", "input_size": 9}]}, [], [], 2),
    ("an input size too small to be a string", {"about": "x", "formats": ["workflow"], "requests": [{"op": "wf_start_once", "input_size": 1}]}, [], [], 2),
    ("a request without an op", {"about": "x", "formats": ["legacy"], "requests": [{"dir": "d"}]}, [], [], 2),
    ("a trace that is not JSON", None, [], [], 2),
    ("streams: the same bytes and status", {"about": "x", "streams": [{"about": "s", "input": "{}\n"}]}, [b'{"ok":true}\n'], [b'{"ok":true}\n'], 0),
    ("streams: one driver exits", {"about": "x", "streams": [{"about": "s", "input": "{}\n"}]}, [b'{"ok":true}\n'], [b"EXIT"], 1),
    ("streams: a reply wanted while the input is open never comes", {"about": "x", "streams": [{"about": "s", "input": "{}\n", "replies_before_end": 1}]}, [b'{"ok":true}\n'], [b"HANG"], 2),
    ("streams: none", {"about": "x", "streams": []}, [], [], 2),
]


def main():
    failed = 0
    for name, trace, first, second, want in CASES:
        with tempfile.TemporaryDirectory(prefix="differential-selftest-") as top:
            traces = os.path.join(top, "traces")
            os.mkdir(traces)
            with open(os.path.join(traces, "case.json"), "w") as f:
                unfixed = isinstance(trace, dict) and trace.get("unfixed", False)
                if unfixed:
                    trace = {key: value for key, value in trace.items() if key != "unfixed"}
                f.write("{" if trace is None else json.dumps(trace))
            engines = []
            for label, replies in (("first", first), ("second", second)):
                path = os.path.join(top, label)
                lead = [] if trace is None or "streams" in trace else [FIXED]
                if unfixed:
                    lead = [] if replies else [b'{"ok":false,"error":"other","message":"no"}\n']
                with open(path, "w") as f:
                    f.write(DRIVER % (lead + replies))
                os.chmod(path, os.stat(path).st_mode | stat.S_IXUSR)
                engines += ["--engine", "%s=%s" % (label, path)]
            done = subprocess.run([sys.executable, RUNNER, "--traces", traces, "--deadline", "2"] + engines, capture_output=True, timeout=120)
            verdict = "ok  " if done.returncode == want else "FAIL"
            failed += done.returncode != want
            print("%s  %s: status %d, want %d" % (verdict, name, done.returncode, want))
            if done.returncode != want:
                print(done.stdout.decode(errors="replace") + done.stderr.decode(errors="replace"))
    # What the runner says, not only how it ends.
    with tempfile.TemporaryDirectory(prefix="differential-selftest-") as top:
        traces = os.path.join(top, "traces")
        os.mkdir(traces)
        with open(os.path.join(traces, "case.json"), "w") as f:
            json.dump(ONE, f)
        paths = []
        for label, replies in (("first", [FIXED, b'{"ok":true}\n']), ("second", [FIXED, b"EXIT"])):
            paths.append(os.path.join(top, label))
            with open(paths[-1], "w") as f:
                f.write(DRIVER % replies)
            os.chmod(paths[-1], os.stat(paths[-1]).st_mode | stat.S_IXUSR)
        said = []
        for extra, want, status in ((["--engine", "second=" + paths[1]], "stand-in: giving up", 2),
                                    (["--engine", "again=" + paths[0], "--format", "segmented"], "skipped case: it names legacy and --format asks for segmented", 2)):
            done = subprocess.run([sys.executable, RUNNER, "--traces", traces, "--deadline", "2", "--engine", "first=" + paths[0]] + extra, capture_output=True, timeout=120)
            text = done.stdout.decode(errors="replace") + done.stderr.decode(errors="replace")
            good = done.returncode == status and want in text
            failed += not good
            said.append(good)
            print("%s  the runner says %r and ends with status %d" % ("ok  " if good else "FAIL", want, status))
            if not good:
                print(text)
    for arguments in (["--engine", "one=/bin/true"], ["--engine", "a=/bin/true", "--engine", "b=/bin/true", "--trace", "seam-requests", "--receipt", "/nonexistent/dir/receipt.json"],
                      ["--engine", "a=/bin/true", "--engine", "b=/bin/true", "--trace", "seam-requests", "--keep", "/proc/nonexistent/keep"], ["--engine", "a=/bin/true", "--engine", "b=/bin/true", "--trace", "no-such-trace"],
                      ["--engine", "a=/nonexistent/driver", "--engine", "b=/nonexistent/driver", "--trace", "seam-requests"]):
        done = subprocess.run([sys.executable, RUNNER] + arguments, capture_output=True, timeout=120)
        failed += done.returncode != 2
        print("%s  arguments %s: status %d, want 2" % ("ok  " if done.returncode == 2 else "FAIL", " ".join(arguments), done.returncode))
    # A retention's staging file has a name no two runs share: trees that differ only in that name are the same,
    # and trees whose staging files differ in content, or in number, are not.
    import importlib.util
    spec = importlib.util.spec_from_file_location("differential", RUNNER)
    runner = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(runner)
    with tempfile.TemporaryDirectory() as top:
        def store(label, files):
            root = os.path.join(top, label)
            os.makedirs(os.path.join(root, "store"))
            for name, data in files.items():
                with open(os.path.join(root, "store", name), "wb") as f:
                    f.write(data)
            return runner.tree(root)
        one = store("a", {"journal.v1": b"j", ".retention-17": b"x", ".retention-900": b"y"})
        for label, files, same in (("other names", {"journal.v1": b"j", ".retention-4": b"y", ".retention-5": b"x"}, True),
                                   ("other content", {"journal.v1": b"j", ".retention-17": b"x", ".retention-900": b"z"}, False),
                                   ("one fewer", {"journal.v1": b"j", ".retention-17": b"x"}, False),
                                   ("a name that is not a staging file's", {"journal.v1": b"j", ".retention-17": b"x", ".retention-9x": b"y"}, False)):
            good = (store(label, files) == one) == same
            failed += not good
            print("%s  staging files with %s: %s" % ("ok  " if good else "FAIL", label, "the same tree" if same else "another tree"))
        # The same for the hidden directory a backup builds: its number is not compared, what it holds is.
        def stores(label, layout):
            root = os.path.join(top, label)
            for name, data in layout.items():
                os.makedirs(os.path.dirname(os.path.join(root, name)), exist_ok=True)
                if data is None:
                    os.makedirs(os.path.join(root, name), exist_ok=True)
                else:
                    with open(os.path.join(root, name), "wb") as f:
                        f.write(data)
            return runner.tree(root)
        one = stores("b", {"store/journal.v1": b"j", ".copy.backup-11": None, ".copy.backup-12/journal.v1": b"x"})
        for label, layout, same in (("other numbers", {"store/journal.v1": b"j", ".copy.backup-98": None, ".copy.backup-7/journal.v1": b"x"}, True),
                                    ("other content", {"store/journal.v1": b"j", ".copy.backup-11": None, ".copy.backup-12/journal.v1": b"y"}, False),
                                    ("another destination", {"store/journal.v1": b"j", ".copy.backup-11": None, ".other.backup-12/journal.v1": b"x"}, False),
                                    ("a file of that name", {"store/journal.v1": b"j", ".copy.backup-11": b"", ".copy.backup-12/journal.v1": b"x"}, False)):
            good = (stores(label, layout) == one) == same
            failed += not good
            print("%s  backup directories with %s: %s" % ("ok  " if good else "FAIL", label, "the same tree" if same else "another tree"))
    print("%d cases, %d failed" % (len(CASES) + 15, failed))
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
