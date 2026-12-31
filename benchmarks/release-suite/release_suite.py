#!/usr/bin/env python3
"""Release benchmark suite: verify pins, run a suite, summarize it and compare it with an earlier release.

Standard library only. Run it as `make bench-release SUITE=streams TAG=v0.6.0`; see README.md.
"""
import argparse
import ctypes
import hashlib
import json
import os
import platform
import re
import shlex
import shutil
import signal
import statistics
import subprocess
import sys
import tarfile
import tempfile
import time
import urllib.request
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent.parent
METRICS = ("records/s", "p50_us", "p95_us", "p99_us", "p99_9_us", "total_rss_KiB")
HIGHER_IS_BETTER = {"records/s"}
VENUE_IDENTITY = ("host", "system", "cpus", "memory_kB", "device", "disks", "filesystem")
METHODS = {
    "connections": "Kafka, NATS, Redis and native connect before timing; the gateway client opens its connections during timed publishing",
    "percentiles": "per trial, the upper edge of a 1% histogram bin; a cell is the median over its trials",
    "total_rss_KiB": "client peak plus the sum of each server process's sampled peak; the peaks can occur at different times",
    "cache": "a new server process each trial; the operating system's file cache is not dropped",
    "durability": "one record a request, acknowledged after the engine's configured sync; configured, not traced",
}


# Fixed in the drivers (run.sh and the Rust core), not settable: the manifest may only state them.
DRIVER_WORKLOAD = {"record_bytes": 512, "producers": [1, 8, 32]}


# Room for the unpacked servers, the Redis build and the trials' data; a full disk can lose even the error message.
MIN_FREE_BYTES = 3 << 30


class Refused(Exception):
    """The run must not proceed."""


class Unclean(Refused):
    """Processes could not be shown to have stopped, so their files must not be removed."""


def load_manifest(path=HERE / "manifest.lock.json"):
    return json.loads(Path(path).read_text())


def digest(path, algorithm):
    h = hashlib.new(algorithm)
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


def pin_of(entry):
    for algorithm, length in (("sha256", 64), ("sha512", 128)):
        value = entry.get(algorithm, "")
        if len(value) == length and set(value) <= set("0123456789abcdef"):
            return algorithm, value
    raise Refused(f"{entry.get('url', '?')}: no usable checksum in the manifest")


def verified_archive(entry, cache):
    """The cached file for one pinned download, fetched if absent. A wrong digest is refused, never replaced."""
    algorithm, want = pin_of(entry)
    target = Path(cache) / want[:16] / entry["url"].rsplit("/", 1)[1]
    if not target.exists():
        target.parent.mkdir(parents=True, exist_ok=True)
        part = target.with_name(target.name + ".part")
        request = urllib.request.Request(entry["url"], headers={"User-Agent": "benchmark-client"})
        try:
            with urllib.request.urlopen(request, timeout=120) as response, open(part, "wb") as out:
                shutil.copyfileobj(response, out)
        except OSError as why:
            raise Refused(f"{entry['url']}: download failed: {why}") from why
        part.rename(target)
    got = digest(target, algorithm)
    if got != want:
        raise Refused(f"{target}: {algorithm} is {got}, the manifest pins {want}")
    return target


def suite_artifacts(manifest, suite):
    spec = manifest["suites"][suite]
    if suite == "streams":
        return sorted({a for e in spec["engines"].values() if e["run"] for a in e.get("artifacts", [])})
    return spec.get("artifacts", [])


def require_driver_workload(spec):
    for key, fixed in DRIVER_WORKLOAD.items():
        if spec.get(key) != fixed:
            raise Refused(f"the manifest says {key} is {spec.get(key)}, but the drivers run {fixed}")


def verify_pins(manifest, suite, key, cache, root=ROOT):
    for name, want in manifest["harness_files"].items():
        got = digest(root / name, "sha256")
        if got != want:
            raise Refused(f"{name} changed: sha256 is {got}, the manifest pins {want}")
    found = {}
    for name in suite_artifacts(manifest, suite):
        entry = manifest["artifacts"][name]["platforms"].get(key)
        if entry is None:
            raise Refused(f"{name}: not pinned for {key}")
        found[name] = verified_archive(entry, cache)
        print(f"pin ok: {name} {manifest['artifacts'][name]['version']}", flush=True)
    return found


def mount_of(path, mounts):
    """(device, type) of the longest mount point that holds path (lines as in /proc/mounts)."""
    path, best, found = os.path.realpath(path), "", ("", "")
    for line in mounts.splitlines():
        fields = line.split()
        point = fields[1].replace("\\040", " ")
        if (path == point or path.startswith(point.rstrip("/") + "/")) and len(point) >= len(best):
            best, found = point, (fields[0], fields[2])
    return found


def backing_disks(node):
    """The physical names under one /sys/dev/block entry, through partitions and device-mapper or md members."""
    node = Path(os.path.realpath(node))
    if not node.is_dir():
        raise Refused(f"{node}: no such block device")
    members = sorted((node / "slaves").iterdir()) if (node / "slaves").is_dir() else []
    if members:
        return sorted({disk for m in members for disk in backing_disks(m)})
    name = node.parent.name if (node / "partition").exists() else node.name
    if not re.fullmatch(r"nvme\d+n\d+|sd[a-z]+|vd[a-z]+|xvd[a-z]+", name):
        raise Refused(f"{name} is not a disk this suite accepts (loop, RAM and network devices are refused)")
    return [name]


def require_local_disk(path, mounts):
    """ext4 on a block device; overlay, network and memory filesystems are refused."""
    device, kind = mount_of(path, mounts)
    if kind != "ext4" or not device.startswith("/dev/"):
        raise Refused(f"{path} is on {kind or 'an unknown filesystem'} ({device or 'no device'}), not ext4 on a block device")
    return device, kind


def require_free_space(path, free=None):
    free = shutil.disk_usage(path).free if free is None else free
    if free < MIN_FREE_BYTES:
        raise Refused(f"{path} has {free / (1 << 30):.1f} GiB free; a run needs {MIN_FREE_BYTES >> 30} GiB")


def parse_receipt(text, engines):
    """Trial lines of benchmarks/clients/run.sh. A FAILED line is kept as a failed trial."""
    names = {f"rust-{spec['run']}": name for name, spec in engines.items() if spec["run"]}
    trials = []
    for line in text.splitlines():
        if not line.startswith("trial="):
            continue
        words = line.split()
        fields = dict(w.split("=", 1) for w in words if "=" in w)
        trial = {
            "engine": names[fields["engine"]],
            "producers": int(fields["workers"]),
            "trial": int(fields["trial"]),
            "ok": "FAILED" not in words and fields.get("result") == "ok",
            "line": line,
        }
        if trial["ok"]:
            trial.update({m: float(fields[m]) for m in METRICS})
            trial.update({k: fields[k] for k in ("client", "client_build") if k in fields})
        trials.append(trial)
    return trials


def summarize(trials, spec):
    """One row an engine and producer count, including engines that were not run and trials that are missing."""
    rows = []
    for name, engine in spec["engines"].items():
        for producers in spec["producers"]:
            row = {"engine": name, "producers": producers}
            if not engine["run"]:
                rows.append({**row, "status": "NOT RUN", "reason": engine["reason"]})
                continue
            mine = [t for t in trials if (t["engine"], t["producers"]) == (name, producers)]
            good = [t for t in mine if t["ok"]]
            row.update(ok=len(good), failed=len(mine) - len(good), missing=len(set(range(1, spec["rounds"] + 1)) - {t["trial"] for t in mine}))
            complete = sorted(t["trial"] for t in mine) == list(range(1, spec["rounds"] + 1))
            row["status"] = "ok" if complete and len(good) == spec["rounds"] else "FAILED"
            if good:
                row["median"] = {m: statistics.median(t[m] for t in good) for m in METRICS}
            rows.append(row)
    return rows


def differences(old, new):
    """Why two releases' figures cannot be compared at all; empty when they can."""
    def differs(a, b, key):
        return a.get(key) is None or a.get(key) != b.get(key)  # absent from both is not a match

    why = [f"venue {k}" for k in VENUE_IDENTITY if differs(old["venue"], new["venue"], k)]
    # the same host and device name can be another kind of disk after a move
    classes = [{"class": (s["venue"].get("storage") or {}).get("class")} for s in (old, new)]
    if differs(*classes, "class"):
        why.append("venue storage class")
    why += [name for name in ("workload", "harness", "methods") if differs(old, new, name)]
    # A release built from its tag brings its own client. A released program measured from another checkout does not,
    # so there a change of client would read as a change between releases.
    released = any(isinstance(s.get("dostoevsky_binary"), dict) for s in (old, new))
    if released and differs(old, new, "client_source"):
        why.append("client_source")
    if not (old.get("tag_exists") and new.get("tag_exists")):
        why.append("an untagged run")
    return why


def delta_table(old, new):
    """Markdown. A percentage is given only for a cell that is ok on both sides of comparable runs of one engine version."""
    before = {(r["engine"], r["producers"]): r for r in old["rows"]}
    out = [
        f"# {old['tag']} to {new['tag']}",
        "",
        f"Venues: {old['venue']['host']} and {new['venue']['host']}.",
        "",
        "The dostoevsky rows compare each release as a whole, client library and server together, not the server alone.",
        "",
        "| Engine | Producers | Metric | " + f"{old['tag']} | {new['tag']} | Change |",
        "|---|---|---|---|---|---|",
    ]
    why = differences(old, new)
    if why:
        out.insert(3, f"**The two runs are not comparable: {', '.join(why)} differ or are missing.**")
    for row in new["rows"]:
        prior = before.get((row["engine"], row["producers"]), {"status": "absent"})
        head = f"| {row['engine']} | {row['producers']} |"
        engine = row["engine"]
        was, now = old.get("versions", {}).get(engine), new.get("versions", {}).get(engine)
        # Our own engines are what changes between releases; every other engine must name the same version twice.
        if why or (not engine.startswith("dostoevsky-") and (was is None or was != now)):
            out.append(f"{head} all | {prior['status']} | {row['status']} | n/a (not comparable) |")
            continue
        if row["status"] != "ok" or prior["status"] != "ok":
            out.append(f"{head} all | {prior['status']} | {row['status']} | n/a |")
            continue
        for metric in METRICS:
            a, b = prior["median"][metric], row["median"][metric]
            change = "n/a"
            if a:
                percent = (b - a) / a * 100
                word = "same" if percent == 0 else "better" if (percent > 0) == (metric in HIGHER_IS_BETTER) else "worse"
                change = f"{percent:+.1f}% {word}"
            out.append(f"{head} {metric} | {a:g} | {b:g} | {change} |")
    return "\n".join(out) + "\n"


def sh(args, **kw):
    print("+", " ".join(map(str, args)), flush=True)
    subprocess.run(args, check=True, **kw)


def output(args):
    return subprocess.check_output(args, cwd=ROOT, text=True).strip()


def why_incomplete(summary):
    """One line naming what keeps a run from being complete; empty when nothing does."""
    cells = {status: sorted({r["engine"] for r in summary["rows"] if r["status"] == status}) for status in ("FAILED", "NOT RUN")}
    why = [f"{status}: {', '.join(names)}" for status, names in cells.items() if names]
    if summary["driver_exit"]:
        why.append(f"the harness exited {summary['driver_exit']}")
    return "; ".join(why)


def publication_needs(manifest, host):
    """What a result still lacks, and the cited storage class of the runner's disk if the manifest has one."""
    needs = ["a one-record sync trace for every engine (benchmarks/syncproof)", "a disconnect fault test", "an independent audit"]
    storage = manifest["runners"].get(host)
    if not storage:
        needs.append(f"the provider's storage class for {host}, with its source, in the manifest")
    return needs, storage


def source_identity(tag, untagged=False, released=False):
    """The checkout that runs the suite. It must be the tag's commit unless a released binary is what gets measured,
    and then the tag must exist: the suite can be newer than the release it measures."""
    if output(["git", "status", "--porcelain"]):
        raise Refused("the working tree is not clean")
    head = output(["git", "rev-parse", "HEAD"])
    tagged = subprocess.run(["git", "rev-parse", "-q", "--verify", f"refs/tags/{tag}^{{commit}}"], cwd=ROOT, capture_output=True, text=True)
    exists = tagged.returncode == 0
    if not exists and (released or not untagged):
        raise Refused(f"tag {tag} does not exist (ARGS=--untagged makes a rehearsal that is never compared)")
    if exists and not released and tagged.stdout.strip() != head:
        raise Refused(f"HEAD is not the commit of tag {tag} (ARGS='--binary …' measures the released program)")
    return {"commit": head, "tag_exists": exists, **({"tag_commit": tagged.stdout.strip()} if released else {})}


def released_binary(manifest, tag, key, path):
    """The released dostoevsky program to measure. Its digest is not the caller's to say: it must be the one the manifest
    records for this tag and platform, which is added in a reviewed change from the release's published checksum."""
    if path is None:
        return None
    entry = manifest["releases"].get(tag, {}).get(key)
    if not entry or not entry.get("checksum_source"):
        raise Refused(f"the manifest records no released program, with its checksum source, for {tag} on {key}")
    path = Path(path).resolve()
    if not path.is_file():
        raise Refused(f"{path} is not a file")
    require_digest(path, entry["sha256"])
    return {"path": str(path), "sha256": entry["sha256"], "checksum_source": entry["checksum_source"]}


def require_digest(path, want):
    got = digest(path, "sha256")
    if got != want:
        raise Refused(f"{path}: sha256 is {got}, the manifest pins {want}")


def staged_copy(binary, work):
    """A private copy, checked after copying, so that a later change to the given path cannot change what runs."""
    copy = Path(work) / "released" / "dostoevsky"
    copy.parent.mkdir(mode=0o700)
    shutil.copyfile(binary["path"], copy)
    copy.chmod(0o500)
    require_digest(copy, binary["sha256"])
    return copy


def prepare_servers(archives, work):
    """Unpack the verified archives afresh and return the variables run.sh reads."""
    dirs = {}
    for name, archive in archives.items():
        dirs[name] = work / name
        with tarfile.open(archive) as tar:
            tar.extractall(dirs[name], filter="data")

    def one(name, pattern):
        found = list(dirs[name].glob(pattern))
        if len(found) != 1:
            raise Refused(f"{name}: expected one {pattern} in the archive")
        return found[0]

    redis = one("redis", "redis-*")
    # The server alone: the top-level target also builds the optional modules, which streams do not use and which need more toolchain.
    sh(["make", "-C", redis / "src", f"-j{os.cpu_count()}", "redis-server"])
    return {
        "BENCH_REDIS_SERVER": str(redis / "src" / "redis-server"),
        "BENCH_NATS_SERVER": str(one("nats", "*/nats-server")),
        "BENCH_KAFKA_HOME": str(one("kafka", "kafka_*")),
        "BENCH_JAVA_HOME": str(one("jdk", "jdk-*")),
    }


def server_programs(root=ROOT):
    """One executable a server: the wrappers that run the one binary's subcommands."""
    return {f"BENCH_{n.upper()}_SERVER": str(root / f"benchmarks/clients/{n}-server.sh") for n in ("native", "gateway")}


def build_clients(server=True):
    if server:
        sh(["make", "rust-build"], cwd=ROOT)
    target = ROOT / ".dev/clients/serve-target"
    sh(["cargo", "build", "--release", "--offline", "--locked", "--manifest-path", "benchmarks/clients/rust/Cargo.toml", "--bin", "serve"],
       cwd=ROOT, env={**os.environ, "CARGO_TARGET_DIR": str(target)})
    shutil.copy2(target / "release/serve", ROOT / ".dev/clients/serve")
    worker = {**os.environ}
    worker.pop("CARGO_TARGET_DIR", None)  # run.sh expects the worker beside its own manifest
    sh(["cargo", "build", "--release", "--offline", "--locked", "--manifest-path", "benchmarks/clients/rust/worker/Cargo.toml"], cwd=ROOT, env=worker)


# The calls benchmarks/syncproof/README.md names; -s 0 keeps tokens and record bytes out of the trace.
STRACE = ("strace -f -ttt -T -yy -s 0 -e trace=openat,read,readv,recvfrom,recvmsg,write,writev,pwrite64,pwritev,pwritev2,"
          "sendto,sendmsg,sendmmsg,sendfile,fsync,fdatasync,sync_file_range,msync,sync,syncfs,io_uring_enter,io_submit")
TRACE_RECORDS = 300
SERVER_VARIABLE = {"native": "BENCH_NATIVE_SERVER", "dostoevsky": "BENCH_GATEWAY_SERVER", "nats": "BENCH_NATS_SERVER",
                   "redis": "BENCH_REDIS_SERVER", "kafka": "BENCH_JAVA_HOME"}


def traced_environment(env, run, directory):
    """env with one engine's server started under strace, one trace file a server start. Kafka's program is the java
    under BENCH_JAVA_HOME, so it gets a home whose bin/java traces the real one."""
    variable = SERVER_VARIABLE[run]
    real = env[variable] + ("/bin/java" if run == "kafka" else "")
    home = Path(directory) / "wrapper"
    wrapper = home / "bin" / "java" if run == "kafka" else home / "server"
    wrapper.parent.mkdir(parents=True)
    # Each start is noted with its pid, which names its trace. Kafka also runs java for its storage tool: only the
    # process given the broker's main class is a server. No argument is written down, as one could hold a token.
    role = 'role=other\nfor a in "$@"; do [ "$a" = kafka.Kafka ] && role=server; done\n' if run == "kafka" else "role=server\n"
    wrapper.write_text(f'#!/bin/sh\n{role}echo "$$ $role" >> {shlex.quote(str(directory))}/starts.log\n'
                       f'exec {STRACE} -o {shlex.quote(str(directory))}/server.$$.trace {shlex.quote(real)} "$@"\n')
    wrapper.chmod(0o700)
    return {**env, variable: str(home if run == "kafka" else wrapper), "CLIENT_ENGINES": run, "BENCH_SKIP_SMOKE": "1",
            "BENCH_TARGET": str(TRACE_RECORDS), "BENCH_WINDOW": "0", "BENCH_ROUNDS": "1", "STOP_WAIT": "60"}


def server_starts(log):
    """The pids of the servers in the order they started: the harness runs the producer counts one after another."""
    return [int(pid) for pid, role in (line.split() for line in log.splitlines()) if role == "server"]


def trace_shortfall(harness_exit, starts, reports):
    """Why one engine's traces do not show three good trials, one a producer count; empty when they can."""
    why = [f"the harness exited {harness_exit}"] if harness_exit else []
    wanted = len(DRIVER_WORKLOAD["producers"])
    # An extra or missing start shifts which producer count each later trace belongs to.
    if starts != wanted or len(reports) != wanted:
        why.append(f"{starts} server starts and {len(reports)} traces, not one of each a producer count")
    if any(r["tool_exit"] for r in reports):
        why.append("syncproof failed on a trace")
    return "; ".join(why)


def binary_identity(binary):
    return {k: binary[k] for k in ("sha256", "checksum_source")} if binary else "built from the commit above"


def trace_engines(spec, env, results):
    """One short traced trial an engine and producer count, apart from the timed trials, and syncproof's report on each
    server's trace. The reports are evidence to be read; nothing here decides that an engine passed."""
    if not shutil.which("strace"):
        raise Refused("strace is not installed")
    tool = ROOT / "benchmarks/syncproof/sync_proof.py"
    traced = {}
    for name, engine in spec["engines"].items():
        if not engine["run"]:
            continue
        directory = results / name
        directory.mkdir()
        with open(directory / "receipt.log", "w") as out, open(directory / "stderr.log", "w") as err:
            code = subprocess.run(["sh", "benchmarks/clients/run.sh"], cwd=ROOT, env=traced_environment(env, engine["run"], directory),
                                  stdout=out, stderr=err).returncode
        reports = []
        log = directory / "starts.log"
        pids = server_starts(log.read_text()) if log.exists() else []
        for number, pid in enumerate(pids):
            trace = directory / f"server.{pid}.trace"
            if not trace.exists():
                continue
            done = subprocess.run([sys.executable, str(tool), str(trace)], capture_output=True, text=True)
            report = trace.with_suffix(".report.txt")
            report.write_text(done.stdout + done.stderr)
            reports.append({"producers": (DRIVER_WORKLOAD["producers"] + [None] * number)[number], "trace": trace.name, "sha256": digest(trace, "sha256"), "report": report.name, "tool_exit": done.returncode})
        traced[name] = {"harness_exit": code, "traces": reports, "shortfall": trace_shortfall(code, len(pids), reports)}
    not_run = sorted(n for n, e in spec["engines"].items() if not e["run"])
    complete = not not_run and not any(e["shortfall"] for e in traced.values())
    return {"complete": complete, "not_run": not_run, "records_a_trial": TRACE_RECORDS, "tool_sha256": digest(tool, "sha256"), "engines": traced}


# The kill tests of benchmarks/recovery, each with the Python module its client needs.
RECOVERY = {"dostoevsky-native": (None, "kill_native.py"), "dostoevsky-gateway": (None, "kill_peers.py"),
            "nats": ("nats-py", "kill_peers.py"),
            "redis": ("redis", "kill_peers.py"), "kafka": ("confluent-kafka", "kill_peers.py")}
RECOVERY_TIMEOUT = 900
VERIFIED = re.compile(r"\backnowledged=(\d+) verified=(\d+)\b")


def pinned_version(package):
    text = (ROOT / "benchmarks/clients/python/requirements.txt").read_text()
    found = re.search(rf"^{re.escape(package)}==([^\s\\]+)", text, re.M)
    if not found:
        raise Refused(f"requirements.txt pins no {package}")
    return found[1]


def installed_version(python, package):
    """The version that interpreter would report, or None. It does not show which file was installed."""
    done = subprocess.run([python, "-c", "import sys; from importlib.metadata import version; print(version(sys.argv[1]))", package],
                          capture_output=True, text=True)
    return None if done.returncode else done.stdout.strip()


def signal_group(pid, number):
    try:
        os.killpg(pid, number)
    except (ProcessLookupError, PermissionError):
        pass  # gone, or (macOS) only zombies are left; survivors are looked for afterwards


def living_processes():
    """{pid: (parent pid, start time)} of every process that is not a zombie. A pid can be reused; a pid with its start
    time names one process. Linux gives both from one read, in clock ticks; elsewhere ps gives whole seconds. The start
    time is None where it cannot be read."""
    found = {}
    if sys.platform.startswith("linux"):
        for entry in os.listdir("/proc"):
            if not entry.isdigit():
                continue
            try:
                # the command, in parentheses, may hold spaces: the numbered fields follow its last ")"
                fields = Path(f"/proc/{entry}/stat").read_text(errors="replace").rsplit(")", 1)[1].split()
            except (FileNotFoundError, ProcessLookupError):
                continue
            if fields[0] != "Z":
                found[int(entry)] = (int(fields[1]), fields[19])
        return found
    ps = subprocess.Popen(["ps", "-A", "-o", "pid=,ppid=,stat=,lstart="], stdout=subprocess.PIPE, text=True)
    table = ps.communicate()[0]
    if ps.returncode:
        raise Unclean(f"ps exited {ps.returncode}: running processes cannot be listed")
    for line in table.splitlines():
        pid, parent, state, *started = line.split()
        if state[0] != "Z" and int(pid) != ps.pid:  # ps lists itself
            found[int(pid)] = (int(parent), " ".join(started) or None)
    return found


def descendants(root, table=None):
    """(pid, start time) of every process below root, whatever its process group: the server driver gives each engine a
    group of its own."""
    table = living_processes() if table is None else table
    found = {root}
    while more := {pid for pid, (parent, _) in table.items() if parent in found} - found:
        found |= more
    return {(pid, table[pid][1]) for pid in found - {root}}


def kill_process(pid, started):
    """SIGKILL the process that has this pid only if it started when the listed one did. On Linux a pidfd holds on to the
    process that is checked; elsewhere the pid could be reused between the check and the signal."""
    handle = None
    try:
        if hasattr(os, "pidfd_open"):
            handle = os.pidfd_open(pid)
        current = living_processes().get(pid)
        if current is None or current[1] != started:
            return
        if handle is None:
            os.kill(pid, signal.SIGKILL)
        else:
            signal.pidfd_send_signal(handle, signal.SIGKILL)
    except (ProcessLookupError, PermissionError):
        pass  # gone, or not ours to signal; survivors are looked for afterwards
    finally:
        if handle is not None:
            os.close(handle)


def exited_unreaped(proc, timeout):
    """True once proc has exited, without collecting it: until it is collected its pid, which is also its process group,
    cannot be given to another process."""
    deadline = time.monotonic() + timeout
    while os.waitid(os.P_PID, proc.pid, os.WEXITED | os.WNOWAIT | os.WNOHANG) is None:
        if time.monotonic() > deadline:
            return False
        time.sleep(0.05)
    return True


def adopt_orphans():
    """On Linux, processes orphaned below this one are handed to it rather than to init, so they stay findable."""
    if sys.platform.startswith("linux") and ctypes.CDLL(None, use_errno=True).prctl(36, 1, 0, 0, 0):  # SUBREAPER
        raise Refused(f"cannot become a child subreaper: {os.strerror(ctypes.get_errno())}")


def reap():
    try:
        while os.waitpid(-1, os.WNOHANG)[0]:
            pass
    except ChildProcessError:
        pass


def stop_leftovers(seen, seconds=10):
    """Kill, and look again, until nothing below this process (nor anything listed earlier, as (pid, start time)) is
    alive. A listed pid that now has another start time belongs to another process and is left alone. macOS has no
    subreaper, so there a process orphaned before it was listed is missed."""
    deadline = time.monotonic() + seconds
    while True:
        reap()
        table = living_processes()
        listed = seen | descendants(os.getpid(), table)
        unknown = sorted(pid for pid, started in listed if pid in table and None in (started, table[pid][1]))
        if unknown:
            raise Unclean(f"processes {unknown} cannot be told from reused pids; the work directory is kept")
        left = {(pid, started) for pid, started in listed if pid in table and table[pid][1] == started}
        if not left:
            return
        if time.monotonic() > deadline:
            raise Unclean(f"processes {sorted(pid for pid, _ in left)} of a recovery test are still running; "
                          "the work directory is kept")
        for pid, started in left:
            kill_process(pid, started)
        time.sleep(0.05)


def run_group(command, timeout, grace=90, **kw):
    """(exit code, output) of a command in its own process group, with nothing it started left running. On timeout the
    group is first asked to stop, which lets the server driver stop its engine; 124 is returned with what it had printed.
    Output goes to a file, not a pipe: a leftover child holding a pipe would make a finished command look hung.
    The caller must have no other child processes."""
    adopt_orphans()
    seen, late = set(), False
    with tempfile.TemporaryFile() as out:
        proc = subprocess.Popen(command, stdout=out, stderr=subprocess.STDOUT, start_new_session=True, **kw)
        try:
            if not exited_unreaped(proc, timeout):
                late = True
                table = living_processes()
                seen = descendants(proc.pid, table)
                if proc.pid in table:
                    seen.add((proc.pid, table[proc.pid][1]))
                signal_group(proc.pid, signal.SIGTERM)
                exited_unreaped(proc, grace)
            signal_group(proc.pid, signal.SIGKILL)  # the leader is not collected yet, so the group is still its own
            proc.wait(timeout=30)
            stop_leftovers(seen)  # also after a normal exit: a test that crashed can leave its server behind
        except Unclean:
            raise
        except BaseException as why:  # any other failure here leaves the cleanup unconfirmed
            raise Unclean(f"cleanup of a recovery test failed ({why!r}); the work directory is kept") from why
        out.seek(0)
        output = out.read().decode(errors="replace")
    return (124, f"{output}\ntimed out after {timeout} s\n") if late else (proc.returncode, output)


def recovery_cell(exit_code, output):
    """ok only for a clean exit whose own line says every acknowledged record was read back."""
    found = VERIFIED.search(output)
    if exit_code or not found or found[1] != found[2] or int(found[1]) == 0:
        return {"status": "FAILED", "exit": exit_code, "line": output.strip().splitlines()[-1] if output.strip() else ""}
    return {"status": "ok", "exit": 0, "acknowledged": int(found[1]), "verified": int(found[2])}


def recover_engines(spec, env, results, python):
    """SIGKILL each server with publishes in flight, restart it on the same files and read every acknowledged record
    back. This is a process kill: the page cache survives it, so it says nothing about power loss."""
    cells = {}
    for name, engine in spec["engines"].items():
        package, script = RECOVERY.get(name, (None, None))
        if not engine["run"] or not script:
            cells[name] = {"status": "NOT RUN", "reason": engine.get("reason") or "no kill test"}
            continue
        client = {}
        if package:
            want, have = pinned_version(package), installed_version(python, package)
            if have != want:
                cells[name] = {"status": "NOT RUN", "reason": f"{package} {want} is pinned; {python} has {have or 'none'}"}
                continue
            client = {"client": f"{package} {have}"}
        argument = env["BENCH_NATIVE_SERVER"] if script == "kill_native.py" else name.removeprefix("dostoevsky-")
        code, output = run_group([python, str(ROOT / "benchmarks/recovery" / script), argument], RECOVERY_TIMEOUT,
                                 cwd=ROOT, env={**env, "PYTHONPATH": str(ROOT / "clients/python")})
        (results / f"{name}.log").write_text(output)
        cells[name] = {**recovery_cell(code, output), **client,
                       "script_sha256": digest(ROOT / "benchmarks/recovery" / script, "sha256")}
    return {"complete": all(c["status"] == "ok" for c in cells.values()), "kind": "SIGKILL of the server process",
            "publishable": False,
            "engines": cells}


REOPEN_LINE = re.compile(r"^engine=\S+ records=(\d+) reopens=(\d+) cache=warm median_s=([0-9.]+) min_s=([0-9.]+) max_s=([0-9.]+) seconds=([0-9.,]+)$", re.M)


def reopen_cell(exit_code, output):
    """ok only for a clean exit whose own line carries one time for every reopen it claims."""
    found = REOPEN_LINE.search(output)
    seconds = [float(s) for s in found[6].split(",")] if found else []
    if exit_code or not found or len(seconds) != int(found[2]):
        return {"status": "FAILED", "exit": exit_code, "line": output.strip().splitlines()[-1] if output.strip() else ""}
    return {"status": "ok", "exit": 0, "records": int(found[1]), "seconds": seconds,
            "median_s": float(found[3]), "min_s": float(found[4]), "max_s": float(found[5])}


def reopen_engines(spec, env, results, python):
    """Stop each server cleanly after the trial's record count, restart it on the same files and time the first read of
    the last record. The file cache is not dropped, so these are warm reopens."""
    cells = {}
    script = ROOT / "benchmarks/recovery/reopen.py"
    for name, engine in spec["engines"].items():
        if not engine["run"]:
            cells[name] = {"status": "NOT RUN", "reason": engine["reason"]}
            continue
        package = RECOVERY.get(name, (None, None))[0]
        client = {}
        if package:
            want, have = pinned_version(package), installed_version(python, package)
            if have != want:
                cells[name] = {"status": "NOT RUN", "reason": f"{package} {want} is pinned; {python} has {have or 'none'}"}
                continue
            client = {"client": f"{package} {have}"}
        run = "gateway" if engine["run"] == "dostoevsky" else engine["run"]
        code, output = run_group([python, str(script), run, "--records", str(spec["target_records"])], RECOVERY_TIMEOUT,
                                 cwd=ROOT, env={**env, "PYTHONPATH": str(ROOT / "clients/python")})
        (results / f"{name}.log").write_text(output)
        cells[name] = {**reopen_cell(code, output), **client}
    return {"complete": all(c["status"] == "ok" for c in cells.values()), "kind": "warm reopen after SIGTERM",
            "script_sha256": digest(script, "sha256"), "publishable": False, "engines": cells}


CATCHUP_LINE = re.compile(r"^engine=\S+ records=(\d+) passes=(\d+) median_s=([0-9.]+) min_s=([0-9.]+) max_s=([0-9.]+) seconds=([0-9.,]+)(?: reads=(batch500))?$", re.M)
# How each client reads a backlog: they are not the same request, so the report says which is which.
CATCHUP_READS = {"native": "one request per record", "gateway": "one request per record",
                 "kafka": "consumer batches of up to 500", "nats": "pull consumer batches of up to 500",
                 "redis": "XRANGE of up to 500"}


def catchup_cell(exit_code, output):
    """ok only for a clean exit whose own line carries one time for every pass it claims."""
    found = CATCHUP_LINE.search(output)
    seconds = [float(s) for s in found[6].split(",")] if found else []
    if exit_code or not found or len(seconds) != int(found[2]):
        return {"status": "FAILED", "exit": exit_code, "line": output.strip().splitlines()[-1] if output.strip() else ""}
    cell = {"status": "ok", "exit": 0, "records": int(found[1]), "seconds": seconds,
            "median_s": float(found[3]), "min_s": float(found[4]), "max_s": float(found[5])}
    if found[7]:  # the script says it read another way than CATCHUP_READS has for this engine
        cell["reads"] = "read_batch of up to 500, pipelined one request per record"
    return cell


# How each client publishes a batch of 500.
BATCH_WRITES = {"native": "pipelined, up to the server's window in flight", "gateway": "one request per record",
                "kafka": "publishes queued with batching on, linger 5 ms", "nats": "500 publishes awaited together",
                "redis": "one pipeline of XADD"}


def batch_engines(spec, env, results, python):
    """Time the trial's record count published in batches of 500, then read every record back."""
    return catchup_engines(spec, env, results, python, "batch.py", ("writes", BATCH_WRITES), "batched publish")


def catchup_engines(spec, env, results, python, program="catchup.py", ways=("reads", CATCHUP_READS),
                    kind="backlog read by a new reader"):
    """Publish the trial's record count, then time a new reader taking the whole backlog from the first record."""
    cells = {}
    script = ROOT / "benchmarks/recovery" / program
    for name, engine in spec["engines"].items():
        if not engine["run"]:
            cells[name] = {"status": "NOT RUN", "reason": engine["reason"]}
            continue
        package = RECOVERY.get(name, (None, None))[0]
        client = {}
        if package:
            want, have = pinned_version(package), installed_version(python, package)
            if have != want:
                cells[name] = {"status": "NOT RUN", "reason": f"{package} {want} is pinned; {python} has {have or 'none'}"}
                continue
            client = {"client": f"{package} {have}"}
        run = "gateway" if engine["run"] == "dostoevsky" else engine["run"]
        code, output = run_group([python, str(script), run, "--records", str(spec["target_records"])], RECOVERY_TIMEOUT,
                                 cwd=ROOT, env={**env, "PYTHONPATH": str(ROOT / "clients/python")})
        (results / f"{name}.log").write_text(output)
        cells[name] = {ways[0]: ways[1][run], **catchup_cell(code, output), **client}
    return {"complete": all(c["status"] == "ok" for c in cells.values()), "kind": kind,
            "script_sha256": digest(script, "sha256"), "publishable": False, "engines": cells}


DISCONNECT_LINE = re.compile(r"^engine=\S+ publish=(acknowledged|raised:\w+) copies=(\d+)$", re.M)


def disconnect_cell(exit_code, output):
    """ok only if the client reported the publish as failed and the server holds it exactly once."""
    found = DISCONNECT_LINE.search(output)
    if exit_code or not found:
        return {"status": "FAILED", "exit": exit_code, "line": output.strip().splitlines()[-1] if output.strip() else ""}
    ok = found[1] != "acknowledged" and found[2] == "1"
    return {"status": "ok" if ok else "FAILED", "exit": 0, "publish": found[1], "copies": int(found[2])}


def disconnect_engines(spec, env, results, python):
    """Deliver one publish to each server, drop the reply and cut the connection, then count the copies it holds."""
    cells = {}
    script = ROOT / "benchmarks/recovery/disconnect.py"
    for name, engine in spec["engines"].items():
        if not engine["run"] or engine["run"] == "kafka":
            cells[name] = {"status": "NOT RUN",
                           "reason": engine.get("reason") or "the client reconnects around the fault proxy"}
            continue
        package = RECOVERY.get(name, (None, None))[0]
        client = {}
        if package:
            want, have = pinned_version(package), installed_version(python, package)
            if have != want:
                cells[name] = {"status": "NOT RUN", "reason": f"{package} {want} is pinned; {python} has {have or 'none'}"}
                continue
            client = {"client": f"{package} {have}"}
        run = "gateway" if engine["run"] == "dostoevsky" else engine["run"]
        code, output = run_group([python, str(script), run], RECOVERY_TIMEOUT, cwd=ROOT,
                                 env={**env, "PYTHONPATH": str(ROOT / "clients/python")})
        (results / f"{name}.log").write_text(output)
        cells[name] = {**disconnect_cell(code, output), **client}
    return {"complete": all(c["status"] == "ok" for c in cells.values()), "kind": "reply dropped and connection cut",
            "script_sha256": digest(script, "sha256"), "publishable": False, "engines": cells}


def run_streams(manifest, tag, archives, work, results, untagged=False, binary=None, trace=False, recovery=None, reopen=None,
                disconnect=None, catchup=None, batch=None):
    spec = manifest["suites"]["streams"]
    source = source_identity(tag, untagged, released=binary is not None)
    device, filesystem = require_local_disk(work, Path("/proc/mounts").read_text())
    require_free_space(work)
    number = os.stat(work).st_dev
    disks = backing_disks(f"/sys/dev/block/{os.major(number)}:{os.minor(number)}")
    build_clients(server=binary is None)
    servers = prepare_servers(archives, work)
    tmp = work / "tmp"
    tmp.mkdir()
    keep = ("PATH", "HOME", "LANG", "USER")
    env = {k: os.environ[k] for k in keep if k in os.environ}
    env.update(servers)
    env.update(server_programs())
    if binary:
        staged = staged_copy(binary, work)
        env["DOSTOEVSKY_BIN"] = str(staged)
    env.update(
        TMPDIR=str(tmp),
        CLIENT_LANGS="rust",
        CLIENT_ENGINES=" ".join(e["run"] for e in spec["engines"].values() if e["run"]),
        BENCH_TARGET=str(spec["target_records"]),
        BENCH_WINDOW=str(spec["window_seconds"]),
        BENCH_ROUNDS=str(spec["rounds"]),
    )
    if recovery:
        env["SERVE_BIN"] = str(ROOT / ".dev/clients/serve")
        taken = recover_engines(spec, env, results, recovery)
        if binary:
            require_digest(staged, binary["sha256"])
        return {"suite": "streams-recovery", "tag": tag, **source, "dostoevsky_binary": binary_identity(binary), **taken}
    if disconnect:
        env["SERVE_BIN"] = str(ROOT / ".dev/clients/serve")
        taken = disconnect_engines(spec, env, results, disconnect)
        if binary:
            require_digest(staged, binary["sha256"])
        return {"suite": "streams-disconnect", "tag": tag, **source, "dostoevsky_binary": binary_identity(binary), **taken}
    if catchup:
        env["SERVE_BIN"] = str(ROOT / ".dev/clients/serve")
        taken = catchup_engines(spec, env, results, catchup)
        if binary:
            require_digest(staged, binary["sha256"])
        return {"suite": "streams-catchup", "tag": tag, **source, "dostoevsky_binary": binary_identity(binary), **taken}
    if batch:
        env["SERVE_BIN"] = str(ROOT / ".dev/clients/serve")
        taken = batch_engines(spec, env, results, batch)
        if binary:
            require_digest(staged, binary["sha256"])
        return {"suite": "streams-batch", "tag": tag, **source, "dostoevsky_binary": binary_identity(binary), **taken}
    if reopen:
        env["SERVE_BIN"] = str(ROOT / ".dev/clients/serve")
        taken = reopen_engines(spec, env, results, reopen)
        if binary:
            require_digest(staged, binary["sha256"])
        return {"suite": "streams-reopen", "tag": tag, **source, "dostoevsky_binary": binary_identity(binary), **taken}
    if trace:
        taken = trace_engines(spec, env, results)
        if binary:
            require_digest(staged, binary["sha256"])
        return {"suite": "streams-trace", "tag": tag, **source, "dostoevsky_binary": binary_identity(binary), **taken}
    venue = {
        "host": platform.node(),
        "system": f"{platform.system()} {platform.release()} {platform.machine()}",
        "cpus": os.cpu_count(),
        "device": device,
        "disks": disks,
        "nvme": all(d.startswith("nvme") for d in disks),
        "filesystem": filesystem,
        "memory_kB": int(Path("/proc/meminfo").read_text().split()[1]),
        "load_start": os.getloadavg()[0],
    }
    with open(results / "receipt.log", "w") as out, open(results / "stderr.log", "w") as err:
        code = subprocess.run(["sh", "benchmarks/clients/run.sh"], cwd=ROOT, env=env, stdout=out, stderr=err).returncode
    venue["load_end"] = os.getloadavg()[0]
    if binary:
        require_digest(staged, binary["sha256"])  # changed during the run: the figures are not the release's
    needs, venue["storage"] = publication_needs(manifest, venue["host"])
    trials = parse_receipt((results / "receipt.log").read_text(), spec["engines"])
    (results / "trials.jsonl").write_text("".join(json.dumps(t) + "\n" for t in trials))
    rows = summarize(trials, spec)
    return {
        "suite": "streams",
        "tag": tag,
        **source,
        "dostoevsky_binary": binary_identity(binary),
        "client_source": output(["git", "rev-parse", "HEAD:clients/rust"]),
        "venue": venue,
        "driver_exit": code,
        "complete": code == 0 and all(r["status"] == "ok" for r in rows),
        "publishable": False,
        "publication_needs": needs,
        "not_covered": spec["not_covered"],
        "workload": {k: spec[k] for k in ("record_bytes", "producers", "rounds", "target_records", "window_seconds")},
        "harness": manifest["harness_files"],
        "methods": METHODS,
        "versions": {n: " ".join(f"{a} {manifest['artifacts'][a]['version']}" for a in e["artifacts"]) for n, e in spec["engines"].items() if e["run"] and "artifacts" in e},
        "manifest_sha256": digest(HERE / "manifest.lock.json", "sha256"),
        "rows": rows,
    }


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--suite", required=True, choices=["all", "streams", "retrieval", "vector", "memory", "workflow"])
    p.add_argument("--tag", required=True)
    p.add_argument("--untagged", action="store_true", help="rehearse before the tag exists")
    p.add_argument("--binary", type=Path, help="measure this released dostoevsky program in place of a build")
    p.add_argument("--trace", action="store_true", help="take the sync traces instead of the timed trials")
    p.add_argument("--recovery", action="store_true", help="run the SIGKILL recovery tests instead of the timed trials")
    p.add_argument("--reopen", action="store_true", help="time warm reopens instead of the timed trials")
    p.add_argument("--disconnect", action="store_true", help="run the disconnect fault test instead of the timed trials")
    p.add_argument("--catchup", action="store_true", help="time a new reader's backlog instead of the timed trials")
    p.add_argument("--batch", action="store_true", help="time batched publishes instead of the timed trials")
    p.add_argument("--python", default=str(ROOT / ".dev/release-suite/venv/bin/python"),
                   help="interpreter holding the hash-pinned clients, for --recovery, --reopen, --catchup, --batch and --disconnect")
    p.add_argument("--previous", help="earlier tag whose results to compare with")
    p.add_argument("--verify-pins", action="store_true", help="verify every pin of the suite and stop")
    p.add_argument("--cache", type=Path, default=ROOT / ".dev/release-suite/cache")
    p.add_argument("--work", type=Path, default=ROOT / ".dev/release-suite/work")
    p.add_argument("--results", type=Path, default=ROOT / ".dev/release-suite/results")
    a = p.parse_args(argv)
    manifest = load_manifest()
    key = f"{platform.system().lower()}-{platform.machine().replace('arm64', 'aarch64').replace('AMD64', 'x86_64')}"
    # A suite that does not exist yet fails the run: "all" must never pass by skipping.
    suites = list(manifest["suites"]) if a.suite == "all" else [a.suite]
    missing = [s for s in suites if manifest["suites"][s]["status"] != "runnable"]
    if missing:
        raise Refused(f"not implemented: {', '.join(missing)}")
    require_driver_workload(manifest["suites"]["streams"])
    binary = released_binary(manifest, a.tag, key, a.binary)
    archives = verify_pins(manifest, "streams", key, a.cache)
    if a.verify_pins:
        return 0
    if a.trace + a.recovery + a.reopen + a.catchup + a.batch + a.disconnect > 1:
        raise Refused("--trace, --recovery, --reopen, --catchup, --batch and --disconnect are separate runs")
    if (a.recovery or a.reopen or a.catchup or a.batch or a.disconnect) and not os.access(a.python, os.X_OK):
        raise Refused(f"{a.python} is not an interpreter (benchmarks/release-suite/README.md)")
    name = "streams-trace" if a.trace else "streams-recovery" if a.recovery else "streams-reopen" if a.reopen else "streams-disconnect" if a.disconnect else "streams-catchup" if a.catchup else "streams-batch" if a.batch else "streams"
    results = a.results / a.tag / name
    if results.exists():
        raise Refused(f"{results} exists; results are never overwritten")
    previous = None
    if a.previous:
        previous = json.loads((a.results / a.previous / "streams.json").read_text())
    if a.work.exists():
        raise Refused(f"{a.work} exists; remove it after looking at what is there")
    a.work.mkdir(parents=True)
    results.mkdir(parents=True)
    keep = False
    try:
        summary = run_streams(manifest, a.tag, archives, a.work, results, a.untagged, binary, a.trace, a.python if a.recovery else None,
                              a.python if a.reopen else None, a.python if a.disconnect else None,
                              a.python if a.catchup else None, a.python if a.batch else None)
    except Unclean:
        keep = True
        raise
    finally:
        if not keep:
            shutil.rmtree(a.work)
    (a.results / a.tag / f"{name}.json").write_text(json.dumps(summary, indent=1) + "\n")
    if a.recovery or a.reopen or a.catchup or a.batch or a.disconnect:
        rest = [f"{n}: {c['status']}" for n, c in summary["engines"].items() if c["status"] != "ok"]
        print(f"{name.removeprefix('streams-')} under {results}" + (f"; incomplete: {', '.join(rest)}" if rest else ""))
        return 0 if summary["complete"] else 1
    if a.trace:
        short = [f"{n} ({e['shortfall']})" for n, e in summary["engines"].items() if e["shortfall"]]
        why = [f"FAILED: {', '.join(short)}"] if short else []
        why += [f"NOT RUN: {', '.join(summary['not_run'])}"] if summary["not_run"] else []
        print(f"traces under {results}; read the reports" + (f"; incomplete: {'; '.join(why)}" if why else ""))
        return 0 if summary["complete"] else 1
    if previous:
        (a.results / a.tag / "streams-delta.md").write_text(delta_table(previous, summary))
    print(f"complete={summary['complete']} publishable={summary['publishable']} results={results.parent}")
    if not summary["complete"]:
        print(f"incomplete: {why_incomplete(summary)}", file=sys.stderr)
    return 0 if summary["complete"] else 1


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Refused as why:
        print(f"refused: {why}", file=sys.stderr)
        sys.exit(2)
