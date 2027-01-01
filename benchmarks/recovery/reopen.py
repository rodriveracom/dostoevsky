"""Warm reopen: stop each server cleanly after N acknowledged records, start it again on the same files and time
how long until the last record can be read.

Run from the repository root with the same Python environment and SERVE_BIN and BENCH_*_SERVER/HOME variables as
kill_peers.py. The operating system's file cache is not dropped, so this is not a cold start.
"""
import argparse
import concurrent.futures
import contextlib
import os
from pathlib import Path
import select
import signal
import socket
import statistics
import subprocess
import tempfile
import time

from kill_peers import ENGINES, restart_command, value

READY_WAIT = 90
POLL = 0.002
# How a server asked to stop with SIGTERM may end: a clean exit, the signal itself, or the JVM's 128+15 (Kafka).
STOPPED = (0, -signal.SIGTERM, 128 + signal.SIGTERM)


class Stalled(BaseException):
    """Not an Exception, so neither the retry loop nor a client library's own handler can swallow it."""


@contextlib.contextmanager
def time_limit(seconds):
    """Bound a block that may hang inside a client. A C call that never returns to Python is not interrupted; the
    release suite's own timeout covers that."""
    def expire(*_):
        raise Stalled(f"no progress within {seconds} s")

    previous = signal.signal(signal.SIGALRM, expire)
    signal.setitimer(signal.ITIMER_REAL, seconds)
    try:
        yield
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous)


def command(engine, directory, addr):
    if engine == "native":  # like the gateway: address and data as arguments, token from the environment
        return [os.environ["BENCH_NATIVE_SERVER"], "-listen", addr, "-data", str(directory / "data")]
    return restart_command(engine, directory, addr)


def running(pid):
    """False once the process has exited, including while its parent has not yet collected it."""
    done = subprocess.run(["ps", "-o", "stat=", "-p", str(pid)], capture_output=True, text=True)
    return done.returncode == 0 and not done.stdout.strip().startswith("Z")


def stop_server(pid, seconds=60):
    """Stop the first server, which is the driver's child: its exit status cannot be read from here."""
    if not running(pid):
        raise RuntimeError("the server had already exited before it was asked to stop")
    os.kill(pid, signal.SIGTERM)
    deadline = time.monotonic() + seconds
    while running(pid):
        if time.monotonic() > deadline:
            raise TimeoutError(f"the server did not stop within {seconds} s of SIGTERM")
        time.sleep(0.02)


def stop_child(process, seconds=60):
    """Stop a server this script started; one that had already exited, or ends any other way, is a failure."""
    if process.poll() is not None:
        raise RuntimeError(f"the reopened server had already exited {process.returncode}")
    process.terminate()
    code = process.wait(timeout=seconds)
    if code not in STOPPED:
        raise RuntimeError(f"the reopened server exited {code} on SIGTERM")


def first_read(client, addr, token, offset, process):
    """(client, record) from the first attempt that succeeds; every failure before the deadline is a retry.

    No client is made until the port accepts: a client that sleeps after a refused connection (nats-py waits 2 s)
    would be timed instead of the server."""
    deadline = time.monotonic() + READY_WAIT
    host, port = addr.rsplit(":", 1)
    while True:
        if process.poll() is not None:
            raise RuntimeError(f"the reopened server exited {process.returncode}")
        reader = None
        try:
            socket.create_connection((host, int(port)), timeout=1).close()
            reader = client(addr, token, 1)
            return reader, reader.read(offset)
        except Exception as why:
            if reader is not None:
                with contextlib.suppress(Exception):
                    reader.close()
            if time.monotonic() > deadline:
                raise TimeoutError(f"no read within {READY_WAIT} s: {type(why).__name__}") from why
            time.sleep(POLL)


def sample_offsets(written):
    """The first, middle and last of the offset-ordered records, each once: a forward-only reader such as Kafka's
    cannot read an offset a second time, and one or two records make the three coincide."""
    return list(dict.fromkeys([written[0], written[len(written) // 2], written[-1]]))


def run(engine, records, reopens):
    with tempfile.TemporaryDirectory() as tmp:
        env = {**os.environ, "TMPDIR": str(Path(tmp).resolve())}
        driver = subprocess.Popen([env["SERVE_BIN"], "-engine", engine], stdin=subprocess.PIPE,
                                  stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True, env=env)
        server = None
        try:
            if not select.select([driver.stdout], [], [], READY_WAIT)[0]:
                raise TimeoutError("initial readiness")
            ready = driver.stdout.readline().split()
            if ready[:1] != ["READY"]:
                raise RuntimeError("initial server start failed")
            fields = dict(item.split("=", 1) for item in ready[1:])
            addr, token, pid = fields["addr"], fields["token"], int(fields["pid"])
            directory, = Path(tmp).glob("bench-serve-*")
            client = ENGINES["dostoevsky" if engine == "gateway" else engine]

            workers = 8
            with contextlib.closing(client(addr, token, workers)) as writer:
                with concurrent.futures.ThreadPoolExecutor(workers) as pool:
                    written = list(zip(pool.map(lambda n: writer.publish(value(n)), range(records)), range(records)))
            written.sort()
            if len({offset for offset, _ in written}) != records:
                raise ValueError("duplicate acknowledged offset")
            samples = sample_offsets(written)
            last_offset, last_number = written[-1]

            secret = {"DOSTOEVSKY_TOKEN": token} if engine in ("native", "gateway") else {}
            seconds = []
            stop_server(pid)
            for _ in range(reopens):
                start = time.monotonic()
                server = subprocess.Popen(command(engine, directory, addr), env={**env, **secret},
                                          stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                with time_limit(READY_WAIT):
                    reader, record = first_read(client, addr, token, last_offset, server)
                    seconds.append(time.monotonic() - start)
                    with contextlib.closing(reader):
                        if record != value(last_number):
                            raise ValueError(f"{engine}: readback differs for {last_offset}")
                    # A fresh reader: the Kafka adapter reads forward only.
                    with contextlib.closing(client(addr, token, 1)) as reader:
                        for offset, number in samples:
                            if reader.read(offset) != value(number):
                                raise ValueError(f"{engine}: readback differs for {offset}")
                stop_child(server)
                server = None
            print(f"engine={engine} records={records} reopens={reopens} cache=warm "
                  f"median_s={statistics.median(seconds):.4f} min_s={min(seconds):.4f} max_s={max(seconds):.4f} "
                  f"seconds={','.join(f'{s:.4f}' for s in seconds)}", flush=True)
        finally:
            if server is not None and server.poll() is None:
                server.kill()
                server.wait()
            driver.stdin.close()
            try:
                driver.wait(timeout=65)
            except subprocess.TimeoutExpired:
                driver.kill()
                driver.wait()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("engine", choices=["native", "gateway", "nats", "redis", "kafka"])
    parser.add_argument("--records", type=int, default=16000)
    parser.add_argument("--reopens", type=int, default=5)
    args = parser.parse_args()
    if args.records < 1 or args.reopens < 1:
        parser.error("--records and --reopens must be positive")
    run(args.engine, args.records, args.reopens)
