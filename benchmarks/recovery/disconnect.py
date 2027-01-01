"""Disconnect fault test: deliver one publish to the server, drop the reply and cut the connection. The client must
report the publish as failed, and the server must then hold exactly one copy: a second copy is a silent retry.

Run from the repository root with the same Python environment and SERVE_BIN and BENCH_*_SERVER/HOME variables as
kill_peers.py. Kafka is not covered: its client reconnects to the address the broker advertises, around the proxy.
"""
import argparse
import contextlib
import os
from pathlib import Path
import select
import socket
import subprocess
import tempfile
import threading
import time

from kill_peers import ENGINES, value

SETTLE = 3.0  # for a retry the client might still send after it has reported the failure
TRIGGER = 512  # this many bytes on one connection after arming is the publish (its record alone); pings are far fewer


class Proxy:
    """Forwards TCP to the server. Once armed, the next publish is forwarded and the first bytes the server sends back
    are discarded with both ends of that connection. Later connections are forwarded, so a retry can get through."""

    def __init__(self, target):
        host, port = target.rsplit(":", 1)
        self.target = (host, int(port))
        self.listener = socket.create_server(("127.0.0.1", 0))
        self.addr = "127.0.0.1:%d" % self.listener.getsockname()[1]
        self.armed = threading.Event()
        self.cut = threading.Event()
        self.lock = threading.Lock()
        self.open = []
        threading.Thread(target=self._accept, daemon=True).start()

    def _accept(self):
        while True:
            try:
                client, _ = self.listener.accept()
                server = socket.create_connection(self.target)
            except OSError:
                return
            self.open += [client, server]
            doomed = threading.Event()
            for source, sink, upstream in ((client, server, True), (server, client, False)):
                threading.Thread(target=self._pump, args=(source, sink, upstream, doomed), daemon=True).start()

    def _pump(self, source, sink, upstream, doomed):
        sent = 0  # bytes seen since arming: TCP may split the publish across any number of reads
        try:
            while data := source.recv(65536):
                if upstream and self.armed.is_set():
                    sent += len(data)
                    with self.lock:
                        if sent >= TRIGGER and self.armed.is_set():
                            self.armed.clear()
                            doomed.set()  # set before forwarding, so the reply cannot slip past
                if not upstream and doomed.is_set():
                    self.cut.set()
                    break
                sink.sendall(data)
        except OSError:
            pass
        for end in (source, sink):
            with contextlib.suppress(OSError):
                end.shutdown(socket.SHUT_RDWR)

    def close(self):
        for end in [self.listener, *self.open]:
            with contextlib.suppress(OSError):
                end.close()


def copies(engine, reader, record, before, after):
    """How many records between the two offsets hold exactly this value."""
    if engine == "redis":  # stream ids are not consecutive: look at the whole stream
        return sum(fields[b"d"] == record for _, fields in reader._r.xrange("events", "-", "+"))
    if not 0 < after - before <= 16:
        raise ValueError(f"offsets {before} and {after} do not bound a countable range")
    return sum(reader.read(offset) == record for offset in range(before + 1, after))


def probe(engine, client, addr, token, settle=SETTLE):
    """(what the publish did, copies the server holds). The offsets around the faulted publish are taken over direct
    connections; only the client under test goes through the proxy."""
    proxy = Proxy(addr)
    try:
        with contextlib.closing(client(addr, token, 1)) as direct:
            tested = client(proxy.addr, token, 1)
            try:
                tested.publish(value(0))  # connection setup is over before the fault
                before = direct.publish(value(1))
                record = os.urandom(512)
                proxy.armed.set()
                try:
                    tested.publish(record)
                    outcome = "acknowledged"
                except Exception as why:
                    outcome = f"raised {type(why).__name__}"
                if not proxy.cut.is_set():
                    raise RuntimeError("the fault was not injected: no publish passed the armed proxy")
                time.sleep(settle)
            finally:
                with contextlib.suppress(Exception):  # closing may flush, and so retry: count after it
                    tested.close()
            after = direct.publish(value(2))
            return outcome, copies(engine, direct, record, before, after)
    finally:
        proxy.close()


def run(engine):
    with tempfile.TemporaryDirectory() as tmp:
        env = {**os.environ, "TMPDIR": str(Path(tmp).resolve())}
        driver = subprocess.Popen([env["SERVE_BIN"], "-engine", engine], stdin=subprocess.PIPE,
                                  stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True, env=env)
        try:
            if not select.select([driver.stdout], [], [], 90)[0]:
                raise TimeoutError("initial readiness")
            ready = driver.stdout.readline().split()
            if ready[:1] != ["READY"]:
                raise RuntimeError("initial server start failed")
            fields = dict(item.split("=", 1) for item in ready[1:])
            outcome, held = probe(engine, ENGINES["dostoevsky" if engine == "gateway" else engine], fields["addr"],
                                  fields["token"])
            print(f"engine={engine} publish={outcome.replace(' ', ':')} copies={held}", flush=True)
        finally:
            driver.stdin.close()
            try:
                driver.wait(timeout=65)
            except subprocess.TimeoutExpired:
                driver.kill()
                driver.wait()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("engine", choices=["native", "gateway", "nats", "redis"])
    run(parser.parse_args().engine)
