"""Offline tests: nothing is downloaded and no server is started."""
import asyncio
import copy
import threading
import socket
import contextlib
import os
import re
import signal
import subprocess
import sys
import tarfile
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

import release_suite as rs

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "recovery"))
import reopen
import catchup
import batch
import disconnect

LINE = (
    "trial={n} engine=rust-{e} workers={w} result=ok acked=10 verified=10 records/s={r} elapsed_s=1.00 p50_us=10 "
    "p95_us=20 p99_us=30 p99_9_us=40 p99_99_us=50 quantiles=bin-upper-1pct total_rss_KiB=100"
)
SPEC = {
    "rounds": 2,
    "producers": [1],
    "engines": {"dostoevsky-gateway": {"run": "dostoevsky"}, "iggy": {"run": None, "reason": "no adapter yet"}},
}


def receipt(*rates):
    return "\n".join(LINE.format(n=i + 1, e="dostoevsky", w=1, r=r) for i, r in enumerate(rates))


def summary(tag, rows, host="h", **changed):
    venue = {**{k: "x" for k in rs.VENUE_IDENTITY}, "host": host, "storage": {"class": "c", "source": "s"}}
    same = {"workload": {"record_bytes": 512}, "harness": {"a": "a"}, "methods": {"b": "b"}, "versions": {"kafka": "kafka 1"}}
    return {"tag": tag, "tag_exists": True, "venue": venue, "rows": rows, **same, **changed}


class Manifest(unittest.TestCase):
    def test_every_artifact_is_pinned_for_every_platform(self):
        m = rs.load_manifest()
        for name, artifact in m["artifacts"].items():
            self.assertEqual(sorted(artifact["platforms"]), sorted(m["platforms"]), name)
            for entry in artifact["platforms"].values():
                rs.pin_of(entry)
                self.assertTrue(entry["url"].startswith("https://"), name)

    def test_harness_files_match_their_pins(self):
        m = rs.load_manifest()
        for name, want in m["harness_files"].items():
            self.assertEqual(rs.digest(rs.ROOT / name, "sha256"), want, f"{name} changed: update the manifest")

    def test_an_unlisted_runner_cannot_be_published(self):
        needs, storage = rs.publication_needs({"runners": {}}, "h")
        self.assertIsNone(storage)
        self.assertIn("storage class for h", needs[-1])
        cited = {"class": "c", "source": "s"}
        self.assertEqual(rs.publication_needs({"runners": {"h": cited}}, "h")[1], cited)

    def test_the_stated_workload_is_the_one_the_drivers_run(self):
        rs.require_driver_workload(rs.load_manifest()["suites"]["streams"])
        for changed in ({"record_bytes": 1024, "producers": [1, 8, 32]}, {"record_bytes": 512, "producers": [1]}):
            with self.assertRaises(rs.Refused):
                rs.require_driver_workload(changed)
        producers = " ".join(map(str, rs.DRIVER_WORKLOAD["producers"]))
        self.assertIn(f"for w in {producers}; do", (rs.ROOT / "benchmarks/clients/run.sh").read_text())
        core = (rs.ROOT / "benchmarks/clients/rust/core/src/lib.rs").read_text()
        self.assertIn(f"RECORD_BYTES: usize = {rs.DRIVER_WORKLOAD['record_bytes']};", core)

    def test_every_harness_source_is_pinned(self):
        pinned = rs.load_manifest()["harness_files"]
        base = rs.ROOT / "benchmarks/clients/rust"
        for path in [*base.glob("*/src/**/*.rs"), *base.glob("**/Cargo.lock"), *base.glob("**/Cargo.toml")]:
            if "target" not in path.parts:
                self.assertIn(path.relative_to(rs.ROOT).as_posix(), pinned)

    def test_server_programs_exist_and_are_pinned(self):
        pinned = rs.load_manifest()["harness_files"]
        for path in map(Path, rs.server_programs().values()):
            self.assertTrue(path.is_file(), path)
            self.assertIn(path.relative_to(rs.ROOT).as_posix(), pinned)

    def test_every_engine_runs_or_says_why_not(self):
        for name, engine in rs.load_manifest()["suites"]["streams"]["engines"].items():
            self.assertTrue(engine["run"] or engine["reason"], name)


class Pins(unittest.TestCase):
    def test_a_wrong_digest_is_refused_and_an_unpinned_entry_too(self):
        with tempfile.TemporaryDirectory() as d:
            source = Path(d) / "a.tar.gz"
            source.write_bytes(b"data")
            entry = {"url": source.as_uri(), "sha256": rs.digest(source, "sha256")}
            cached = rs.verified_archive(entry, Path(d) / "cache")
            cached.write_bytes(b"changed")
            with self.assertRaises(rs.Refused):
                rs.verified_archive(entry, Path(d) / "cache")
            with self.assertRaises(rs.Refused):
                rs.verified_archive({"url": source.as_uri()}, d)

    def test_an_unimplemented_suite_fails_the_run(self):
        for suite in ("all", "vector"):
            with self.assertRaisesRegex(rs.Refused, "not implemented"):
                rs.main(["--suite", suite, "--tag", "v0"])

    def test_only_ext4_on_a_block_device_is_accepted(self):
        mounts = "/dev/sda1 / ext4 rw 0 0\nt /scratch tmpfs rw 0 0\noverlay /o overlay rw 0 0\nh:/x /n nfs4 rw 0 0\n"
        self.assertEqual(rs.require_local_disk("/work", mounts), ("/dev/sda1", "ext4"))
        for path in ("/scratch/x", "/o/x", "/n/x"):
            with self.assertRaises(rs.Refused):
                rs.require_local_disk(path, mounts)


class Disks(unittest.TestCase):
    def test_the_backing_chain_ends_on_a_real_disk(self):
        with tempfile.TemporaryDirectory() as d:
            sys_ = Path(d)
            (sys_ / "nvme0n1/nvme0n1p2").mkdir(parents=True)
            (sys_ / "nvme0n1/nvme0n1p2/partition").touch()
            self.assertEqual(rs.backing_disks(sys_ / "nvme0n1/nvme0n1p2"), ["nvme0n1"])
            (sys_ / "dm-0/slaves").mkdir(parents=True)
            (sys_ / "dm-0/slaves/p").symlink_to(sys_ / "nvme0n1/nvme0n1p2")
            self.assertEqual(rs.backing_disks(sys_ / "dm-0"), ["nvme0n1"])
            (sys_ / "loop0").mkdir()
            (sys_ / "dm-0/slaves/q").symlink_to(sys_ / "loop0")
            for bad in ("dm-0", "loop0", "absent"):
                with self.assertRaises(rs.Refused):
                    rs.backing_disks(sys_ / bad)


class LockFiles(unittest.TestCase):
    def test_worker_lock_names_the_local_client_at_its_current_version(self):
        # The runner builds the worker with --locked, so a release that bumps the client alone stops every run.
        version = re.search(r'^version = "([^"]+)"', (rs.ROOT / "clients/rust/Cargo.toml").read_text(), re.M)[1]
        lock = (rs.ROOT / "benchmarks/clients/rust/worker/Cargo.lock").read_text()
        self.assertIn(f'name = "dostoevsky-client"\nversion = "{version}"\n', lock)


class Released(unittest.TestCase):
    def test_only_the_program_the_manifest_records_for_that_tag_is_measured(self):
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / "dostoevsky"
            path.write_bytes(b"program")
            entry = {"sha256": rs.digest(path, "sha256"), "checksum_source": "https://example.invalid/SHA256SUMS"}
            manifest = {"releases": {"v1": {"linux-x86_64": entry}}}
            self.assertIsNone(rs.released_binary(manifest, "v1", "linux-x86_64", None))
            found = rs.released_binary(manifest, "v1", "linux-x86_64", path)
            for tag, key in (("v2", "linux-x86_64"), ("v1", "linux-aarch64")):
                with self.assertRaisesRegex(rs.Refused, "records no released program"):
                    rs.released_binary(manifest, tag, key, path)
            staged = rs.staged_copy(found, d)
            path.write_bytes(b"another program")
            rs.require_digest(staged, entry["sha256"])  # the copy does not follow the given path
            with self.assertRaisesRegex(rs.Refused, "the manifest pins"):
                rs.released_binary(manifest, "v1", "linux-x86_64", path)

    def test_a_released_binary_needs_the_tag_but_not_its_checkout(self):
        def git(tag_code):
            done = mock.Mock(returncode=tag_code, stdout="t" * 40 + "\n")
            return mock.patch.object(rs, "output", side_effect=["", "h" * 40]), mock.patch.object(rs.subprocess, "run", return_value=done)

        a, b = git(0)
        with a, b:
            self.assertEqual(rs.source_identity("v1", released=True)["tag_commit"], "t" * 40)
        a, b = git(0)
        with a, b, self.assertRaisesRegex(rs.Refused, "not the commit"):
            rs.source_identity("v1")
        a, b = git(1)
        with a, b, self.assertRaisesRegex(rs.Refused, "does not exist"):
            rs.source_identity("v1", untagged=True, released=True)


class Incomplete(unittest.TestCase):
    def test_the_reason_names_what_failed_and_what_did_not_run(self):
        rows = [{"engine": "kafka", "status": "ok"}, {"engine": "iggy", "status": "NOT RUN"}]
        self.assertEqual(rs.why_incomplete({"rows": rows, "driver_exit": 0}), "NOT RUN: iggy")
        rows.append({"engine": "nats", "status": "FAILED"})
        self.assertEqual(rs.why_incomplete({"rows": rows, "driver_exit": 3}), "FAILED: nats; NOT RUN: iggy; the harness exited 3")


class Trace(unittest.TestCase):
    def test_each_engine_is_started_under_strace_for_a_short_counted_trial(self):
        env = {v: "/opt/x y/" + v for v in rs.SERVER_VARIABLE.values()}
        for engine in rs.load_manifest()["suites"]["streams"]["engines"].values():
            if not engine["run"]:
                continue
            with tempfile.TemporaryDirectory() as d:
                run = engine["run"]
                got = rs.traced_environment(env, run, d)
                variable = rs.SERVER_VARIABLE[run]
                wrapper = Path(got[variable]) / "bin/java" if run == "kafka" else Path(got[variable])
                text = wrapper.read_text()
                self.assertIn(" -s 0 ", text)
                # Run the wrapper with a stand-in for strace: it notes which processes are servers.
                stub = Path(d) / "strace"
                stub.write_text("#!/bin/sh\nexit 0\n")
                stub.chmod(0o755)
                for args in (["kafka.Kafka", "server.properties"], ["kafka.tools.StorageTool", "format"]):
                    subprocess.run([str(wrapper), *args], check=True, env={"PATH": f"{d}:/bin:/usr/bin"})
                log = (Path(d) / "starts.log").read_text()
                self.assertNotIn("format", log)
                self.assertEqual(len(rs.server_starts(log)), 1 if run == "kafka" else 2)
                self.assertIn(f"'/opt/x y/{variable}" + ("/bin/java'" if run == "kafka" else "'"), text)
                self.assertEqual((got["CLIENT_ENGINES"], got["BENCH_ROUNDS"], got["BENCH_WINDOW"]), (run, "1", "0"))


class TraceShortfall(unittest.TestCase):
    def test_a_failed_trial_report_or_missing_trace_is_incomplete(self):
        good = [{"tool_exit": 0}] * 3
        self.assertEqual(rs.trace_shortfall(0, 3, good), "")
        for code, starts, reports, why in ((1, 3, good, "harness exited 1"), (0, 3, good[:2], "3 server starts and 2 traces"),
                                           (0, 4, good, "4 server starts and 3 traces"), (0, 2, good[:2], "2 server starts"),
                                           (0, 3, good[:2] + [{"tool_exit": 1}], "syncproof failed")):
            self.assertIn(why, rs.trace_shortfall(code, starts, reports))


class Comparable(unittest.TestCase):
    def test_a_released_program_needs_the_same_client_on_both_sides(self):
        released = {"dostoevsky_binary": {"sha256": "a"}}
        old = summary("a", [], client_source="one", **released)
        self.assertNotIn("client_source", rs.differences(old, summary("b", [], client_source="one", **released)))
        for new in (summary("b", [], client_source="two", **released), summary("b", [], client_source="two"), summary("b", [])):
            self.assertIn("client_source", rs.differences(old, new))
        built = rs.differences(summary("a", [], client_source="one"), summary("b", [], client_source="two"))
        self.assertNotIn("client_source", built)  # both built from their tags: the client is part of the release


class TraceCompleteness(unittest.TestCase):
    def test_engines_with_no_adapter_keep_a_trace_run_incomplete(self):
        spec = {"engines": {"iggy": {"run": None, "reason": "no adapter yet"}}}
        with mock.patch.object(rs.shutil, "which", return_value="/usr/bin/strace"):
            taken = rs.trace_engines(spec, {}, Path("."))
        self.assertEqual((taken["complete"], taken["not_run"], taken["engines"]), (False, ["iggy"], {}))


class Recovery(unittest.TestCase):
    def test_only_a_clean_exit_with_every_record_read_back_is_ok(self):
        line = "engine=redis signal=SIGKILL producers=8 acknowledged=500 verified={} \n"
        self.assertEqual(rs.recovery_cell(0, line.format(500))["status"], "ok")
        for code, output in ((1, line.format(500)), (0, line.format(499)), (0, ""), (0, "acknowledged=0 verified=0")):
            self.assertEqual(rs.recovery_cell(code, output)["status"], "FAILED")

    def test_the_kill_test_looks_for_the_directory_the_server_driver_makes(self):
        driver = (rs.ROOT / "benchmarks/clients/rust/serve/src/main.rs").read_text()
        self.assertIn('format!("bench-serve-', driver)
        self.assertIn('glob("bench-serve-*")', (rs.ROOT / "benchmarks/recovery/kill_peers.py").read_text())

    def test_a_hung_test_is_a_failed_cell_with_its_output_kept(self):
        spec = {"engines": {"dostoevsky-native": {"run": "native"}}}
        with tempfile.TemporaryDirectory() as d, mock.patch.object(rs, "run_group", return_value=(124, "started\ntimed out\n")):
            taken = rs.recover_engines(spec, {"BENCH_NATIVE_SERVER": "s"}, Path(d), "python3")
            self.assertEqual((taken["engines"]["dostoevsky-native"]["status"], taken["publishable"]), ("FAILED", False))
            self.assertIn("timed out", (Path(d) / "dostoevsky-native.log").read_text())

    def test_a_timeout_stops_the_whole_process_group(self):
        with tempfile.TemporaryDirectory() as d:
            mark = Path(d) / "alive"
            # a child that would write the mark after the parent's deadline if it survived
            script = f"(sleep 2; : > '{mark}') & echo started; wait"
            code, output = rs.run_group(["sh", "-c", script], timeout=0.5, grace=5)
            time.sleep(2.5)
            self.assertEqual(code, 124)
            self.assertIn("started", output)
            self.assertFalse(mark.exists())

    def test_a_child_in_its_own_group_that_ignores_term_is_stopped_too(self):
        with tempfile.TemporaryDirectory() as d:
            mark = Path(d) / "pid"
            child = ("import os,signal,time; os.setpgrp(); signal.signal(signal.SIGTERM, signal.SIG_IGN); "
                     f"open({str(mark)!r},'w').write(str(os.getpid())); time.sleep(60)")
            parent = f"import subprocess,sys,time; subprocess.Popen([sys.executable,'-c',{child!r}], stdout=subprocess.DEVNULL); time.sleep(60)"
            code, _ = rs.run_group([sys.executable, "-c", parent], timeout=2, grace=1)
            self.assertEqual(code, 124)
            self.assertNotIn(int(mark.read_text()), rs.living_processes())

    def test_a_child_left_by_a_test_that_exited_is_stopped(self):
        with tempfile.TemporaryDirectory() as d:
            mark = Path(d) / "pid"
            child = f"import os,time; os.setpgrp(); open({str(mark)!r},'w').write(str(os.getpid())); time.sleep(60)"
            parent = ("import os,subprocess,sys,time; subprocess.Popen([sys.executable,'-c'," + repr(child) + "], stdout=subprocess.DEVNULL)\n"
                      f"while not os.path.exists({str(mark)!r}) or not open({str(mark)!r}).read(): time.sleep(0.05)")
            code, _ = rs.run_group([sys.executable, "-c", parent], timeout=30)
            self.assertEqual(code, 0)
            if sys.platform.startswith("linux"):  # macOS cannot adopt an orphan: see stop_leftovers
                self.assertNotIn(int(mark.read_text()), rs.living_processes())
            else:
                os.kill(int(mark.read_text()), signal.SIGKILL)

    def test_a_listed_pid_that_was_reassigned_is_left_alone(self):
        with mock.patch.object(rs, "living_processes", return_value={4242: (1, "later")}), \
                mock.patch.object(rs, "kill_process") as kill:
            rs.stop_leftovers({(4242, "earlier")})
        kill.assert_not_called()

    def test_a_pid_whose_identity_cannot_be_established_keeps_the_work_directory(self):
        for listed, now in ((None, "x"), ("x", None)):
            with self.subTest(listed=listed, now=now), mock.patch.object(rs, "kill_process") as kill, \
                    mock.patch.object(rs, "living_processes", return_value={4242: (1, now)}):
                with self.assertRaisesRegex(rs.Unclean, "work directory is kept"):
                    rs.stop_leftovers({(4242, listed)})
                kill.assert_not_called()

    def test_a_process_is_signalled_only_with_its_own_start_time(self):
        proc = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
        self.addCleanup(proc.wait)
        self.addCleanup(proc.kill)
        started = rs.living_processes()[proc.pid][1]
        rs.kill_process(proc.pid, "another time")
        with self.assertRaises(subprocess.TimeoutExpired):
            proc.wait(timeout=0.3)
        rs.kill_process(proc.pid, started)
        self.assertEqual(proc.wait(timeout=10), -signal.SIGKILL)

    def test_a_cleanup_step_that_raises_is_unclean(self):
        failures = [("stop_leftovers", OSError("ps did not start")), ("stop_leftovers", ValueError("bad ps row")),
                    ("signal_group", subprocess.TimeoutExpired("test", 30))]
        for step, failure in failures:
            with self.subTest(failure=failure), mock.patch.object(rs, step, side_effect=failure):
                with self.assertRaisesRegex(rs.Unclean, "work directory is kept"):
                    rs.run_group(["true"], timeout=5)

    def test_the_work_directory_is_removed_unless_cleanup_is_unconfirmed(self):
        for failure, kept in ((rs.Unclean("survivor"), True), (rs.Refused("other"), False)):
            with self.subTest(kept=kept), tempfile.TemporaryDirectory() as d:
                work = Path(d) / "work"
                argv = ["--suite", "streams", "--tag", "v0.0.0", "--work", str(work), "--results", str(Path(d) / "results")]
                with mock.patch.object(rs, "verify_pins"), mock.patch.object(rs, "released_binary", return_value=None), \
                        mock.patch.object(rs, "require_driver_workload"), \
                        mock.patch.object(rs, "run_streams", side_effect=failure):
                    with self.assertRaises(type(failure)):
                        rs.main(argv)
                self.assertEqual(work.exists(), kept)

    def test_the_gateway_has_its_own_kill_test(self):
        spec = {"engines": {"dostoevsky-gateway": {"run": "dostoevsky"}}}
        line = "engine=gateway acknowledged=3 verified=3"
        with tempfile.TemporaryDirectory() as d, mock.patch.object(rs, "run_group", return_value=(0, line)) as run:
            taken = rs.recover_engines(spec, {}, Path(d), "python3")
        command = run.call_args.args[0]
        self.assertEqual((command[1].rsplit("/", 1)[1], command[2], taken["complete"]), ("kill_peers.py", "gateway", True))

    def test_another_client_version_is_not_run(self):
        spec = {"engines": {"redis": {"run": "redis"}}}
        with mock.patch.object(rs, "installed_version", return_value="0.0.1"):
            cell = rs.recover_engines(spec, {}, Path("."), "python3")["engines"]["redis"]
        self.assertEqual(cell["status"], "NOT RUN")
        self.assertIn(rs.pinned_version("redis"), cell["reason"])

    def test_engines_without_a_client_or_a_test_are_not_run(self):
        spec = {"engines": {"kafka": {"run": "kafka"}, "iggy": {"run": None, "reason": "no adapter yet"}}}
        with mock.patch.object(rs, "installed_version", return_value=None):
            taken = rs.recover_engines(spec, {}, Path("."), "python3")
        self.assertEqual((taken["complete"], {c["status"] for c in taken["engines"].values()}), (False, {"NOT RUN"}))


class Space(unittest.TestCase):
    def test_a_nearly_full_disk_is_refused(self):
        with self.assertRaisesRegex(rs.Refused, "GiB free"):
            rs.require_free_space(".", free=rs.MIN_FREE_BYTES - 1)
        rs.require_free_space(".", free=rs.MIN_FREE_BYTES)


class Build(unittest.TestCase):
    def test_only_the_redis_server_is_built(self):
        with tempfile.TemporaryDirectory() as tmp:
            top = Path(tmp) / "redis-1.0"
            (top / "src").mkdir(parents=True)
            archive = Path(tmp) / "redis.tar.gz"
            with tarfile.open(archive, "w:gz") as tar:
                tar.add(top, arcname="redis-1.0")
            work = Path(tmp) / "work"
            with mock.patch.object(rs, "sh") as sh:
                with self.assertRaises(KeyError):  # only redis is given; the other servers are looked up after its build
                    rs.prepare_servers({"redis": archive}, work)
            args = sh.call_args.args[0]
            self.assertEqual((args[2], args[-1]), (work / "redis/redis-1.0/src", "redis-server"))


class Results(unittest.TestCase):
    def test_medians_and_engines_that_were_not_run(self):
        rows = rs.summarize(rs.parse_receipt(receipt(100, 200), SPEC["engines"]), SPEC)
        self.assertEqual((rows[0]["status"], rows[0]["median"]["records/s"]), ("ok", 150))
        self.assertEqual(rows[1]["status"], "NOT RUN")

    def test_a_failed_or_missing_trial_fails_the_cell(self):
        failed = receipt(100) + "\ntrial=2 engine=rust-dostoevsky workers=1 FAILED worker_exit_1"
        row = rs.summarize(rs.parse_receipt(failed, SPEC["engines"]), SPEC)[0]
        self.assertEqual((row["status"], row["ok"], row["failed"]), ("FAILED", 1, 1))
        row = rs.summarize(rs.parse_receipt(receipt(100), SPEC["engines"]), SPEC)[0]
        self.assertEqual((row["status"], row["missing"]), ("FAILED", 1))

    def test_a_repeated_trial_id_does_not_stand_in_for_a_missing_round(self):
        line = LINE.format(n=1, e="dostoevsky", w=1, r=100)
        row = rs.summarize(rs.parse_receipt(line + "\n" + line, SPEC["engines"]), SPEC)[0]
        self.assertEqual((row["status"], row["missing"]), ("FAILED", 1))

    def test_delta_refuses_changed_workload_version_or_an_untagged_run(self):
        rows = rs.summarize(rs.parse_receipt(receipt(100, 100), SPEC["engines"]), SPEC)
        for changed in ({"workload": {"record_bytes": 1}}, {"methods": {}, "harness": {"a": "b"}}, {"tag_exists": False}):
            table = rs.delta_table(summary("a", rows), summary("b", rows, **changed))
            self.assertIn("not comparable", table, changed)
            self.assertNotIn("%", table, changed)

    def test_delta_refuses_identities_absent_from_both_runs(self):
        rows = rs.summarize(rs.parse_receipt(receipt(100, 100), SPEC["engines"]), SPEC)
        bare = summary("a", rows)
        del bare["harness"]
        self.assertNotIn("%", rs.delta_table(bare, bare))
        competitor = [{**rows[0], "engine": "kafka"}]
        unversioned = summary("a", competitor, versions={})
        self.assertNotIn("%", rs.delta_table(unversioned, unversioned))
        self.assertIn("%", rs.delta_table(summary("a", competitor), summary("b", competitor)))
        upgraded = summary("b", competitor, versions={"kafka": "kafka 2"})
        self.assertNotIn("%", rs.delta_table(summary("a", competitor), upgraded))

    def test_delta_marks_direction_and_refuses_failed_cells_and_other_venues(self):
        old = rs.summarize(rs.parse_receipt(receipt(100, 100), SPEC["engines"]), SPEC)
        new = rs.summarize(rs.parse_receipt(receipt(50, 50), SPEC["engines"]), SPEC)
        table = rs.delta_table(summary("a", old), summary("b", new))
        self.assertIn("| records/s | 100 | 50 | -50.0% worse |", table)
        self.assertIn("client library and server together", table)
        broken = copy.deepcopy(new)
        broken[0]["status"] = "FAILED"
        self.assertIn("| all | ok | FAILED | n/a |", rs.delta_table(summary("a", old), summary("b", broken)))
        other = rs.delta_table(summary("a", old), summary("b", new, host="other"))
        self.assertIn("not comparable", other)
        self.assertNotIn("%", other)


class Reopen(unittest.TestCase):
    LINE = "engine=redis records=10 reopens=2 cache=warm median_s=0.0150 min_s=0.0100 max_s=0.0200 seconds=0.0100,0.0200"

    def test_a_complete_line_is_read(self):
        cell = rs.reopen_cell(0, "noise\n" + self.LINE + "\n")
        self.assertEqual((cell["status"], cell["records"], cell["seconds"]), ("ok", 10, [0.01, 0.02]))

    def test_a_failed_exit_or_a_missing_time_fails_the_cell(self):
        self.assertEqual(rs.reopen_cell(1, self.LINE)["status"], "FAILED")
        self.assertEqual(rs.reopen_cell(0, self.LINE.replace(",0.0200", ""))["status"], "FAILED")
        self.assertEqual(rs.reopen_cell(0, "")["status"], "FAILED")


class ReopenShutdown(unittest.TestCase):
    def child(self, body):
        process = subprocess.Popen([sys.executable, "-c", f"import signal, sys, time\n{body}"], stdout=subprocess.PIPE)
        self.addCleanup(process.stdout.close)
        self.addCleanup(process.wait)
        self.addCleanup(process.kill)
        return process

    def waiting(self, on_term):
        process = self.child(f"{on_term}\nprint(flush=True)\ntime.sleep(60)")
        process.stdout.readline()
        return process

    def test_a_server_that_stops_when_asked_passes(self):
        reopen.stop_child(self.waiting("signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))"))
        reopen.stop_child(self.waiting("pass"))

    def test_a_server_that_already_exited_fails_even_with_status_zero(self):
        for status in (0, 3):
            process = self.child(f"sys.exit({status})")
            process.wait()
            with self.assertRaisesRegex(RuntimeError, "already exited"):
                reopen.stop_child(process)

    def test_an_uncollected_first_server_that_already_exited_fails(self):
        process = self.child("pass")
        process.stdout.read()
        deadline = time.monotonic() + 10
        while reopen.running(process.pid) and time.monotonic() < deadline:
            time.sleep(0.01)
        with self.assertRaisesRegex(RuntimeError, "already exited"):
            reopen.stop_server(process.pid)

    def test_an_error_status_on_sigterm_fails(self):
        with self.assertRaisesRegex(RuntimeError, "exited 3"):
            reopen.stop_child(self.waiting("signal.signal(signal.SIGTERM, lambda *_: sys.exit(3))"))

    def test_a_hung_block_is_interrupted_past_an_except_exception(self):
        with self.assertRaises(reopen.Stalled):
            with reopen.time_limit(0.05):
                try:
                    time.sleep(10)
                except Exception:
                    pass


class StorageClass(unittest.TestCase):
    def test_a_change_or_absence_of_storage_class_withholds_the_delta_and_is_named(self):
        def at(storage):
            result = summary("v1", [])
            result["venue"]["storage"] = storage
            return result

        local = {"class": "local", "source": "s"}
        self.assertEqual(rs.differences(at(local), at({"class": "local", "source": "newer"})), [])
        for other in ({"class": "network", "source": "s"}, None):
            self.assertEqual(rs.differences(at(local), at(other)), ["venue storage class"])
            self.assertIn("venue storage class", rs.delta_table(at(local), at(other)))


class FakeStore:
    """A length-free line server: each 512-byte record sent is stored and answered with its offset."""

    def __init__(self):
        self.records = []
        self.listener = socket.create_server(("127.0.0.1", 0))
        self.addr = "127.0.0.1:%d" % self.listener.getsockname()[1]
        threading.Thread(target=self.accept, daemon=True).start()

    def accept(self):
        with contextlib.suppress(OSError):
            while True:
                threading.Thread(target=self.serve, args=(self.listener.accept()[0],), daemon=True).start()

    def serve(self, connection):
        with connection, contextlib.suppress(OSError):
            while record := connection.recv(512, socket.MSG_WAITALL):
                self.records.append(record)
                connection.sendall(b"%d\n" % (len(self.records) - 1))

    def client(self, retries):
        store = self

        class Client:
            def __init__(self, addr, token, workers):
                host, port = addr.rsplit(":", 1)
                self.addr, self.socket = (host, int(port)), None

            def publish(self, data):
                for attempt in range(retries + 1):
                    self.socket = self.socket or socket.create_connection(self.addr, timeout=10)
                    self.socket.sendall(data)
                    if reply := self.socket.recv(64):
                        return int(reply)
                    self.close()
                raise ConnectionError("no reply")

            def read(self, offset):
                return store.records[offset]

            def close(self):
                if self.socket:
                    self.socket.close()
                    self.socket = None

        return Client


class Disconnect(unittest.TestCase):
    def probe(self, retries):
        store = FakeStore()
        self.addCleanup(store.listener.close)
        return disconnect.probe("fake", store.client(retries), store.addr, "", settle=0.1)

    def test_a_client_that_reports_the_cut_leaves_one_copy(self):
        self.assertEqual(self.probe(0), ("raised ConnectionError", 1))

    def test_a_client_that_retries_silently_is_caught(self):
        self.assertEqual(self.probe(1), ("acknowledged", 2))

    def test_only_a_reported_failure_with_one_copy_is_ok(self):
        line = "engine=redis publish={} copies={}"
        self.assertEqual(rs.disconnect_cell(0, line.format("raised:ConnectionError", 1))["status"], "ok")
        for publish, held in (("acknowledged", 1), ("acknowledged", 2), ("raised:X", 2), ("raised:X", 0)):
            self.assertEqual(rs.disconnect_cell(0, line.format(publish, held))["status"], "FAILED")
        self.assertEqual(rs.disconnect_cell(1, line.format("raised:X", 1))["status"], "FAILED")


class CatchupTest(unittest.TestCase):
    def test_every_value_is_checked_in_offset_order(self):
        class Reader:
            def __init__(self, held):
                self.held = held

            def read(self, offset):
                return self.held[offset]

        written = [(10, 0), (11, 1)]
        catchup.drain(Reader({10: catchup.value(0), 11: catchup.value(1)}), written)
        with self.assertRaises(ValueError):
            catchup.drain(Reader({10: catchup.value(0), 11: catchup.value(0)}), written)

    def test_a_cell_is_ok_only_with_a_time_for_every_pass(self):
        line = "engine=nats records=10 passes={} median_s=0.1 min_s=0.1 max_s=0.2 seconds=0.1,0.2"
        self.assertEqual(rs.catchup_cell(0, line.format(2))["status"], "ok")
        self.assertEqual(rs.catchup_cell(0, line.format(3))["status"], "FAILED")
        self.assertEqual(rs.catchup_cell(1, line.format(2))["status"], "FAILED")


class ScanTest(unittest.TestCase):
    """The paging in the Redis and NATS scans, without a broker."""

    def redis(self, count):
        import adapters
        rows = [(b"7-%d" % n, {b"d": b"%d" % n}) for n in range(count)]
        asked = []

        class Stream:
            def xrange(self, topic, start, end, count):
                asked.append(start)
                after = start.startswith("(")
                first = adapters.pack_id(start.lstrip("("))
                return [r for r in rows if adapters.pack_id(r[0]) > first - (not after)][:count]

        reader = object.__new__(adapters.Redis)
        reader._r = Stream()
        return reader, [adapters.pack_id(r[0]) for r in rows], asked

    def test_redis_pages_past_500_without_repeating_or_skipping(self):
        reader, offsets, asked = self.redis(1201)
        self.assertEqual(list(reader.scan(offsets)), [b"%d" % n for n in range(1201)])
        self.assertEqual(asked, ["7-0", "(7-499", "(7-999", "(7-1200"])

    def test_redis_refuses_a_missing_or_unexpected_record(self):
        reader, offsets, _ = self.redis(3)
        with self.assertRaises(LookupError):
            list(reader.scan(offsets + [offsets[-1] + 1]))
        with self.assertRaises(LookupError):
            list(reader.scan([offsets[0], offsets[2]]))

    def test_nats_fetches_batches_until_every_sequence_arrived_and_unsubscribes(self):
        import adapters
        import types
        js = types.ModuleType("nats.js")
        js.api = types.SimpleNamespace(ConsumerConfig=lambda **kw: kw, AckPolicy=types.SimpleNamespace(NONE="none"))
        message = lambda n: types.SimpleNamespace(data=b"%d" % n, metadata=types.SimpleNamespace(
            sequence=types.SimpleNamespace(stream=n)))
        batches = [[message(n) for n in (1, 2)], [message(n) for n in (3, 4, 5)]]
        closed = []

        class Consumer:
            async def fetch(self, batch, timeout):
                return batches.pop(0)

            async def unsubscribe(self):
                closed.append(True)

        class Stream:
            async def pull_subscribe(self, subject, config):
                return Consumer()

        reader = object.__new__(adapters.Nats)
        reader._js = Stream()
        reader._run = asyncio.run
        with mock.patch.dict(sys.modules, {"nats": types.ModuleType("nats"), "nats.js": js}):
            self.assertEqual(list(reader.scan([1, 2, 3, 4, 5])), [b"1", b"2", b"3", b"4", b"5"])
        self.assertEqual((batches, closed), ([], [True]))


class NativeScan(unittest.TestCase):
    def reader(self, count, batched=True, cap=1000):
        import adapters
        import types
        record = lambda n: types.SimpleNamespace(offset=n, value=b"%d" % n)
        asked = []

        class Client:
            def read(self, topic, partition, offset):
                asked.append((offset, 1))
                return record(offset)

        if batched:
            def read_batch(self, topic, partition, offset, limit):
                asked.append((offset, limit))
                return [record(n) for n in range(offset, min(offset + min(limit, cap), count))]
            Client.read_batch = read_batch
        reader = object.__new__(adapters.Native)
        reader.clients = [Client()]
        return reader, asked

    def test_batches_cover_every_offset_once_including_short_replies(self):
        reader, asked = self.reader(1201, cap=400)
        self.assertEqual(list(reader.scan(list(range(1201)))), [b"%d" % n for n in range(1201)])
        self.assertEqual(asked, [(0, 500), (400, 500), (800, 401), (1200, 1)])
        self.assertEqual(reader.scan_way, "batch500")

    def test_an_early_end_or_an_unexpected_offset_is_refused(self):
        reader, _ = self.reader(3)
        with self.assertRaises(LookupError):
            list(reader.scan([0, 1, 2, 3]))
        with self.assertRaises(LookupError):
            list(reader.scan([0, 2]))

    def test_a_client_without_read_batch_reads_one_at_a_time(self):
        reader, asked = self.reader(3, batched=False)
        self.assertEqual(list(reader.scan([0, 1, 2])), [b"0", b"1", b"2"])
        self.assertEqual((asked, reader.scan_way), ([(0, 1), (1, 1), (2, 1)], None))

    def test_the_report_names_the_batched_read(self):
        line = "engine=native records=10 passes=2 median_s=0.1 min_s=0.1 max_s=0.2 seconds=0.1,0.2"
        self.assertNotIn("reads", rs.catchup_cell(0, line))
        self.assertIn("read_batch", rs.catchup_cell(0, line + " reads=batch500")["reads"])


class BatchTest(unittest.TestCase):
    def test_records_are_sent_in_batches_and_returned_in_offset_order(self):
        sizes = []

        class Writer:
            def publish_many(self, values):
                sizes.append(len(values))
                first = sum(sizes[:-1])
                return list(range(first, first + len(values)))[::-1]

        written = batch.send(Writer(), 1201)
        self.assertEqual(sizes, [500, 500, 201])
        self.assertEqual([offset for offset, _ in written], list(range(1201)))
        self.assertEqual(written[0], (0, 499))

    def test_a_client_without_a_batch_call_publishes_one_at_a_time_and_duplicates_are_refused(self):
        class Writer:
            def publish(self, data):
                return 7

        with self.assertRaises(ValueError):
            batch.send(Writer(), 2)


if __name__ == "__main__":
    unittest.main()
