"""Consumer catch-up: publish N records, then time a new reader taking all of them from the first.

Each engine reads the way its client offers (an adapter's scan, or else one read per record). Run from the repository
root with the same Python environment and SERVE_BIN and BENCH_*_SERVER/HOME variables as kill_peers.py. The servers
are not restarted and no file cache is dropped, so this reads what the server may still hold in memory.
"""
import argparse
import concurrent.futures
import contextlib
import os
from pathlib import Path
import select
import statistics
import subprocess
import tempfile
import time

from kill_peers import ENGINES, value
from reopen import READY_WAIT, time_limit

PASS_WAIT = 300


def drain(reader, written):
    """Read every (offset, number) in order and check each value."""
    offsets = [offset for offset, _ in written]
    scan = getattr(reader, "scan", None)
    values = scan(offsets) if scan else map(reader.read, offsets)
    for (offset, number), got in zip(written, values, strict=True):
        if got != value(number):
            raise ValueError(f"readback differs for {offset}")


def run(engine, records, passes):
    with tempfile.TemporaryDirectory() as tmp:
        env = {**os.environ, "TMPDIR": str(Path(tmp).resolve())}
        driver = subprocess.Popen([env["SERVE_BIN"], "-engine", engine], stdin=subprocess.PIPE,
                                  stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True, env=env)
        try:
            if not select.select([driver.stdout], [], [], READY_WAIT)[0]:
                raise TimeoutError("initial readiness")
            ready = driver.stdout.readline().split()
            if ready[:1] != ["READY"]:
                raise RuntimeError("initial server start failed")
            fields = dict(item.split("=", 1) for item in ready[1:])
            client = ENGINES["dostoevsky" if engine == "gateway" else engine]
            workers = 8
            with contextlib.closing(client(fields["addr"], fields["token"], workers)) as writer:
                with concurrent.futures.ThreadPoolExecutor(workers) as pool:
                    written = sorted(zip(pool.map(lambda n: writer.publish(value(n)), range(records)), range(records)))
            if len({offset for offset, _ in written}) != records:
                raise ValueError("duplicate acknowledged offset")
            seconds = []
            for _ in range(passes):
                with contextlib.closing(client(fields["addr"], fields["token"], 1)) as reader:
                    with time_limit(PASS_WAIT):
                        start = time.monotonic()
                        drain(reader, written)
                        seconds.append(time.monotonic() - start)
                    way = getattr(reader, "scan_way", None)
            print(f"engine={engine} records={records} passes={passes} "
                  f"median_s={statistics.median(seconds):.4f} min_s={min(seconds):.4f} max_s={max(seconds):.4f} "
                  f"seconds={','.join(f'{s:.4f}' for s in seconds)}" + (f" reads={way}" if way else ""), flush=True)
        finally:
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
    parser.add_argument("--passes", type=int, default=5)
    args = parser.parse_args()
    if args.records < 1 or args.passes < 1:
        parser.error("--records and --passes must be positive")
    run(args.engine, args.records, args.passes)
