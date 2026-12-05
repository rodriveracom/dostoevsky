#!/usr/bin/env python3
"""Runs the two command-line tools of each engine on the same directories with the same arguments, and compares them.

  cli_compare.py --go-repair BIN --rust-repair BIN --go-storage BIN --rust-storage BIN --go-driver BIN

For every case each engine's tool gets its own copy of the same directory. What must be equal: the exit status, standard
output, standard error, and every file left behind anywhere in the engine's own directory, which holds the working
directory and what a case writes beside it. Three things are made equal before comparing, because they differ from run
to run in one engine too: the directory the case runs in, the name the tool was started by (which Go's usage text
repeats), and the numbers that end the names of the files and directories a tool creates (a time in
"journal.v1.damaged-N" and "journal.v1.pre-upgrade-N", a random number in ".NAME.backup-N"). Two entries of one
directory that differ only in such a number stay two: they are told apart by what they hold.

An argument is text or bytes. Some cases name directories and files whose names are not UTF-8. A file system that
refuses such a name with "illegal byte sequence" cannot hold them: those cases are then reported as skipped, each on
a line of its own, and the last line says how many and why. Any other error in making such a name ends the run with
status 2. --all-cases makes a skipped case a failure: the run then ends with status 1 unless every case was compared.

The stores are written by the Go conformance driver with its clock fixed, and then damaged by this script.
Exit status: 0 every case is the same in both engines, 1 a case differs, 2 the comparison could not be made.
"""
import argparse
import errno
import importlib.util
import json
import os
import re
import shutil
import struct
import subprocess
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
spec = importlib.util.spec_from_file_location("differential", os.path.join(HERE, "differential.py"))
differential = importlib.util.module_from_spec(spec)
spec.loader.exec_module(differential)

TABLE = []
for n in range(256):
    c = n
    for _ in range(8):
        c = (c >> 1) ^ 0x82F63B78 if c & 1 else c >> 1
    TABLE.append(c)


def crc32c(data):
    c = 0xFFFFFFFF
    for b in data:
        c = TABLE[(c ^ b) & 0xFF] ^ (c >> 8)
    return c ^ 0xFFFFFFFF


def frame(payload, signature=b"DOST0002"):
    head = signature + struct.pack(">II", len(payload), crc32c(payload))
    return head + struct.pack(">I", crc32c(head)) + payload


CONFIG = {"Node": "a", "Nodes": ["a"], "Topics": {"events": 1}}


def drive(driver, root, requests):
    """Writes a store with the Go conformance driver, its clock fixed."""
    lines = [{"op": "fix_inputs", "start": 1800000000000000000, "step": 1000, "seed": 7}] + requests
    done = subprocess.run([driver], input="".join(json.dumps(r) + "\n" for r in lines).encode(), cwd=root, capture_output=True)
    replies = [json.loads(line) for line in done.stdout.splitlines()]
    if done.returncode != 0 or len(replies) != len(lines) or not all(r.get("ok") for r in replies):
        raise SystemExit("cli_compare.py: the driver could not write a store: %s %s" % (done.stdout[-300:], done.stderr[-300:]))


def fixtures(driver, root):
    """Every directory the cases use, under root. Returns whether names that are not UTF-8 could be made."""
    opened = {"op": "open", "node": "a", "nodes": ["a"], "topics": {"events": 1}}
    work = [
        {"op": "publish_batch", "items": [{"topic": "events", "value": "YQ==", "id": "a%d" % i} for i in range(5)]},
        {"op": "commit_batch", "topic": "events", "group": "g", "offset": 0, "next": 3, "state": "cw=="},
        {"op": "close"},
    ]
    drive(driver, root, [dict(opened, dir="legacy", segmented=False)] + work)
    drive(driver, root, [dict(opened, dir="segmented", segmented=True)] + work[:2] + [
        {"op": "retain", "floors": [{"topic": "events", "partition": 0, "floor": 1}]}, {"op": "close"}])
    journal = open(os.path.join(root, "legacy", "journal.v1"), "rb").read()

    def store(name, data):
        os.makedirs(os.path.join(root, name))
        with open(os.path.join(root, name, "journal.v1"), "wb") as f:
            f.write(data)

    store("torn", journal[:-7])
    middle = bytearray(journal)
    middle[len(journal) // 2] ^= 0x41
    store("damaged-middle", bytes(middle))
    last = bytearray(journal)
    last[-3] ^= 0x41
    store("damaged-last", bytes(last))
    store("zero-tail", journal + bytes(64))
    store("not-an-entry", journal + frame(b"not json"))
    store("not-an-entry-then-more", journal + frame(b"[1,2]") + frame(b'{"Fence":1}'))
    store("empty", b"")
    store("garbage", b"this is no journal at all, and it is longer than one header")
    old = b"".join(frame(json.dumps(p, separators=(",", ":")).encode(), b"DOST0001") for p in (
        {"Config": CONFIG},
        {"Record": {"Topic": "events", "Number": 0, "Key": "", "Value": "YQ==", "ID": "", "Offset": 0, "Time": "2026-11-30T10:00:00Z"}},
    ))
    store("old", old)
    store("old-torn", old[:-5])
    store("old-damaged", old[:30] + b"\x00" + old[31:])
    store("old-first-write", b"DOST0001\x00\x00")
    store("workflow", b"DOST-WORKFLOW-02\n" + bytes(40))
    os.makedirs(os.path.join(root, "no-journal"))
    os.makedirs(os.path.join(root, "journal-is-a-directory", "journal.v1"))
    os.makedirs(os.path.join(root, "taken"))
    for name, text in (("config.json", json.dumps(CONFIG)), ("config-other-node.json", json.dumps(dict(CONFIG, Node="b", Nodes=["b"]))),
                       ("config-resized.json", json.dumps(dict(CONFIG, Topics={"events": 2}))), ("config-not-json.json", "{not json"),
                       ("config-wrong-type.json", '{"Node": 5}'), ("config-null.json", "null"), ("config-empty.json", ""),
                       ("config-more.json", json.dumps(dict(CONFIG, Extra=1)))):
        with open(os.path.join(root, name), "w") as f:
            f.write(text)
    # A path that goes up after a symbolic link: "store" is where the cleaned path leads, "other/store" where the path
    # as spelled leads.
    shutil.copytree(os.path.join(root, "damaged-middle"), os.path.join(root, "store"))
    shutil.copytree(os.path.join(root, "legacy"), os.path.join(root, "other", "store"))
    os.makedirs(os.path.join(root, "other", "sub"))
    os.symlink(os.path.join("other", "sub"), os.path.join(root, "link"))
    # Names that are not UTF-8, each beside the name a lossy conversion would turn it into, holding something else.
    try:
        there = os.fsencode(root)
        shutil.copytree(os.path.join(there, b"legacy"), os.path.join(there, b"x\xff"))
        shutil.copytree(os.path.join(there, b"damaged-middle"), os.path.join(there, "x\ufffd".encode()))
        shutil.copyfile(os.path.join(there, b"config.json"), os.path.join(there, b"c\xff.json"))
        shutil.copyfile(os.path.join(there, b"config-other-node.json"), os.path.join(there, "c\ufffd.json".encode()))
        return True
    except OSError as e:
        # One error means "this file system holds no such name" (APFS gives it). Any other is a failure of the run.
        if e.errno != errno.EILSEQ:
            print("cli_compare.py: cannot make a name that is not UTF-8: %s" % e, file=sys.stderr)
            sys.exit(2)
        return False


STORES = ["legacy", "segmented", "torn", "damaged-middle", "damaged-last", "zero-tail", "not-an-entry", "not-an-entry-then-more",
          "empty", "garbage", "old", "old-torn", "old-damaged", "old-first-write", "workflow", "no-journal", "journal-is-a-directory",
          "nowhere"]

REPAIR = [[], ["-h"], ["-help"], ["--help"], ["-x"], ["-data"], ["-data", "legacy", "extra"], ["extra", "-data", "legacy"],
          ["-repair"], ["-data", ""], ["-data=legacy"], ["--data=legacy"], ["-data", "legacy", "--"], ["-data", "legacy", "--", "x"],
          ["-data", "legacy", "-discard-later-frames"], ["-data", "legacy", "-repair", "-upgrade"],
          ["-data", "legacy", "-repair=maybe"], ["-data", "legacy", "-repair=false", "-discard-later-frames"],
          ["-data", "legacy", "-repair=F"], ["-data", "damaged-middle", "-repair=1", "-discard-later-frames=T"],
          ["-data", "legacy", "---repair"], ["-data", "legacy", "-=x"], ["-data", "legacy", "-"], ["-data", "torn", "-data", "legacy"],
          ["-data", "./legacy/../legacy/"], ["-data", "legacy/journal.v1"]]
for name in STORES:
    REPAIR += [["-data", name], ["-data", name, "-repair"], ["-data", name, "-repair", "-discard-later-frames"], ["-data", name, "-upgrade"]]
# A flag whose name begins with a character of several bytes, or with a byte that is no character.
REPAIR += [["-\u00e9"], ["-\u00e9=1"], ["--\u00e9"], ["-\u20acx=y", "-data", "legacy"], ["-data", "legacy", "-repair=\u00e9"],
           [b"-\xff"], [b"-\xff=1"], ["-data", "legacy", b"-repair=\xff"], ["-data", "legacy", b"\xff"]]
# The directory that was named, not another: after a symbolic link, and with a name that is not UTF-8.
for name in ("link/../store", "link/../other/store", b"x\xff", "x\ufffd", b"x\xff/"):
    REPAIR += [["-data", name], ["-data", name, "-repair", "-discard-later-frames"], ["-data", name, "-upgrade"]]
REPAIR += [[b"-data=x\xff", "-repair"]]

C = ["-config", "config.json"]
STORAGE = [[], ["-h"], ["-help"], ["-x"], ["-mode"], ["-data", "legacy"], C, ["-data", "legacy"] + C + ["extra"],
           ["-data", "legacy"] + C + ["-mode", "other"], ["-data", "legacy"] + C + ["-mode", ""],
           ["-data", "legacy"] + C + ["-dest", "out"], ["-data", "legacy"] + C + ["-mode", "backup"],
           ["-data", "legacy"] + C + ["-mode", "migrate"], ["-data", "legacy"] + C + ["-mode", "prepare-ids", "-dest", "out"],
           ["-data", "legacy", "-config", "nowhere.json"], ["-data", "legacy", "-config", "legacy"],
           ["-data", "legacy", "-config", "config-not-json.json"], ["-data", "legacy", "-config", "config-wrong-type.json"],
           ["-data", "legacy", "-config", "config-null.json"], ["-data", "legacy", "-config", "config-empty.json"],
           ["-data", "legacy", "-config", "config-more.json"], ["-data", "legacy", "-config", "config-other-node.json"],
           ["-data", "legacy", "-config", "config-resized.json"], ["-data", "segmented", "-config", "config-other-node.json"],
           ["-data", "segmented", "-config", "config-resized.json"],
           ["--mode=verify", "--data=segmented", "--config=config.json"]]
for name in STORES:
    STORAGE += [["-data", name] + C, ["-data", name] + C + ["-mode", "prepare-ids"], ["-data", name] + C + ["-mode", "backup", "-dest", "out"],
                ["-data", name] + C + ["-mode", "migrate", "-dest", "out"]]
for name in ("legacy", "segmented"):
    for dest in ("taken", "legacy", "out/inner", "nowhere/inner", "../outside", "./a/../out/", ""):
        STORAGE += [["-data", name] + C + ["-mode", "backup", "-dest", dest], ["-data", name] + C + ["-mode", "migrate", "-dest", dest]]

STORAGE += [["-\u00e9"], ["-\u00e9=1"], [b"-\xff"], ["-data", "legacy"] + C + ["-mode", b"\xff"], ["-data", "legacy"] + C + ["-mode", "\u00e9"]]
for name in ("link/../store", "link/../other/store", b"x\xff", "x\ufffd"):
    STORAGE += [["-data", name] + C, ["-data", name] + C + ["-mode", "backup", "-dest", "link/../out"],
                ["-data", name] + C + ["-mode", "migrate", "-dest", b"out\xff"],
                ["-data", name] + C + ["-mode", "backup", "-dest", b"../beside\xff"]]
STORAGE += [["-data", "legacy", "-config", b"c\xff.json"], ["-data", "legacy", "-config", "c\ufffd.json"],
            ["-data", b"x\xff", "-config", b"c\xff.json", "-mode", "backup", "-dest", b"x\xff/../y\xff"],
            ["-data", "legacy", "-config", b"nowhere\xff.json"], [b"-data=x\xff", b"--config=c\xff.json"]]

NUMBERED = re.compile(rb"(journal\.v1\.(?:damaged|pre-upgrade)-|\.backup-)[0-9]+")


def alias(found):
    """The tree with the numbers gone from the names the tools number. Entries that then share a name are kept apart:
    they are numbered in the order of what they hold, which does not depend on the engine."""
    groups = {}
    for name, item in found.items():
        groups.setdefault(NUMBERED.sub(rb"\1N", os.fsencode(name)), []).append(item)
    out = {}
    for name, items in groups.items():
        items.sort(key=repr)
        for i, item in enumerate(items):
            out[name if len(items) == 1 else name + b"#%d" % i] = item
    return out


def shown(arg):
    if isinstance(arg, bytes):
        return repr(arg)
    return repr(arg) if arg == "" else arg


def run(tool, args, template, top, label):
    """One tool on its own copy of the directories. Returns what is compared."""
    root = os.path.join(top, label)
    shutil.copytree(template, os.path.join(root, "work"), symlinks=True)
    link = os.path.join(root, "tool")
    os.symlink(os.path.abspath(tool), link)   # both engines' tools are started by the same name
    try:
        done = subprocess.run([link] + args, cwd=os.path.join(root, "work"), capture_output=True, stdin=subprocess.DEVNULL, timeout=120)
    except subprocess.TimeoutExpired:
        raise SystemExit("cli_compare.py: %s %s did not end" % (tool, " ".join(shown(a) for a in args)))

    def said(stream):
        return NUMBERED.sub(rb"\1N", stream.replace(os.fsencode(root), b"<run>"))

    # Everything this engine's run could reach by a relative path: the working directory and what lies beside it.
    os.unlink(link)
    files = alias(differential.tree(root))
    shutil.rmtree(root)
    return {"status": done.returncode, "stdout": said(done.stdout), "stderr": said(done.stderr), "files": files}


def differing_files(a, b):
    """The names that are not the same in the two trees, a few of them."""
    names = sorted(name for name in set(a) | set(b) if a.get(name) != b.get(name))
    return ", ".join(repr(name) for name in names[:6]) + (" and %d more" % (len(names) - 6) if len(names) > 6 else "")


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    for name in ("go-repair", "rust-repair", "go-storage", "rust-storage", "go-driver"):
        parser.add_argument("--" + name, required=True)
    parser.add_argument("--all-cases", action="store_true", help="end with status 1 if any case was skipped")
    parser.add_argument("--show", action="store_true", help="print what each case answered, not only whether the engines agree")
    args = parser.parse_args()
    differing, skipped, statuses = 0, 0, {}
    with tempfile.TemporaryDirectory() as top:
        template = os.path.join(top, "template")
        os.makedirs(template)
        any_bytes = fixtures(os.path.abspath(args.go_driver), template)
        for tool, go, rust, cases in (("dost-repair", args.go_repair, args.rust_repair, REPAIR), ("dost-storage", args.go_storage, args.rust_storage, STORAGE)):
            for case in cases:
                if not any_bytes and any(isinstance(arg, bytes) or "\ufffd" in arg for arg in case):
                    skipped += 1
                    print("skipped %s %s  (this file system holds no name that is not UTF-8)" % (tool, " ".join(shown(x) for x in case)))
                    continue
                a, b = run(go, case, template, top, "go"), run(rust, case, template, top, "rust")
                same = a == b
                differing += not same
                statuses[(tool, a["status"])] = statuses.get((tool, a["status"]), 0) + 1
                print("%s  %s %s  (status %d)" % ("same  " if same else "DIFFER", tool, " ".join(shown(x) for x in case), a["status"]))
                if args.show and same:
                    for stream in ("stdout", "stderr"):
                        for line in a[stream].decode(errors="replace").splitlines():
                            print("          %s: %s" % (stream, line))
                if not same:
                    for key in ("status", "stdout", "stderr"):
                        if a[key] != b[key]:
                            print("        go   %s: %r" % (key, a[key]))
                            print("        rust %s: %r" % (key, b[key]))
                    if a["files"] != b["files"]:
                        print("        files: %s" % differing_files(a["files"], b["files"]))
    for (tool, status), count in sorted(statuses.items()):
        print("%s: %d cases ended with status %d in Go" % (tool, count, status))
    compared = len(REPAIR) + len(STORAGE) - skipped
    if skipped:
        print("%d cases, %d different, %d skipped: NOT COVERED, the cases with names that are not UTF-8, which this file system refuses" % (compared, differing, skipped))
    else:
        print("%d cases, %d different, %d skipped" % (compared, differing, skipped))
    return 1 if differing or (skipped and args.all_cases) else 0


if __name__ == "__main__":
    sys.exit(main())
