"""Batched publish: one producer sends N records in batches, waiting for each batch to be acknowledged.

Each engine batches the way its client offers (an adapter's publish_many, or else one publish per record). Run from the
repository root with the same Python environment and SERVE_BIN and BENCH_*_SERVER/HOME variables as kill_peers.py.
"""
import argparse
import contextlib
import os
from pathlib import Path
import select
import statistics
import subprocess
import tempfile
import time

from catchup import drain
from kill_peers import ENGINES, value
from reopen import READY_WAIT, time_limit

BATCH = 500
PASS_WAIT = 300


def send(writer, records, batch=BATCH, first=0):
    """Publish records first..first+records-1 and return (offset, number) in offset order."""
    many = getattr(writer, "publish_many", None)
    written = []
    for start in range(first, first + records, batch):
        values = [value(n) for n in range(start, min(start + batch, first + records))]
        offsets = many(values) if many else [writer.publish(v) for v in values]
        written += zip(offsets, range(start, start + len(values)), strict=True)
    if len({offset for offset, _ in written}) != records:
        raise ValueError("duplicate acknowledged offset")
    return sorted(written)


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
            seconds = []
            for number in range(passes):
                with contextlib.closing(client(fields["addr"], fields["token"], 1)) as writer:
                    with time_limit(PASS_WAIT):
                        start = time.monotonic()
                        # Payloads differ between passes, so an earlier pass's offsets cannot pass this read-back.
                        written = send(writer, records, first=number * records)
                        seconds.append(time.monotonic() - start)
                with contextlib.closing(client(fields["addr"], fields["token"], 1)) as reader:
                    with time_limit(PASS_WAIT):
                        drain(reader, written)
            print(f"engine={engine} records={records} passes={passes} "
                  f"median_s={statistics.median(seconds):.4f} min_s={min(seconds):.4f} max_s={max(seconds):.4f} "
                  f"seconds={','.join(f'{s:.4f}' for s in seconds)}", flush=True)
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
