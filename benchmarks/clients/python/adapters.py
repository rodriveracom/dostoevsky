"""One adapter per engine. Each takes the server's address and token and offers
publish(bytes) -> offset (returned only after the engine's durable acknowledgment, never retried),
read(offset) -> bytes, and close(). Third-party libraries are imported only by the adapter that
needs them, so the rest of the worker runs with the standard library alone."""
import asyncio
import importlib.metadata
import os
import threading

from core import AmbiguousOutcome

TOPIC = "events"


def _version(dist: str) -> str:
    """The package's name and the version pip installed, from the installed metadata."""
    return f"{dist}-{importlib.metadata.version(dist)}"


def build_id(path: str) -> str:
    """The git commit of the checkout `path` lives in, and whether it has uncommitted changes
    ("<12 hex>" or "<12 hex>-dirty"); "unknown" when git cannot say."""
    import subprocess
    try:
        here = os.path.dirname(os.path.abspath(path))
        sha = subprocess.run(["git", "-C", here, "rev-parse", "--short=12", "HEAD"], capture_output=True, text=True, timeout=10, check=True).stdout.strip()
        dirty = subprocess.run(["git", "-C", here, "status", "--porcelain", "--untracked-files=no", "--", "."], capture_output=True, text=True, timeout=10, check=True).stdout.strip()
        return sha + ("-dirty" if dirty else "")
    except Exception:  # noqa: BLE001 - identity is best effort and says so
        return "unknown"


def own_client_name(module_file: str) -> str:
    """'<name>-<version>' read from the client's own pyproject.toml next to its package, not typed here."""
    import tomllib
    path = os.path.join(os.path.dirname(os.path.abspath(module_file)), "..", "pyproject.toml")
    try:
        with open(path, "rb") as f:
            meta = tomllib.load(f)["project"]
        return f"{meta['name']}-{meta['version']}"
    except (OSError, KeyError, ValueError) as e:
        raise RuntimeError("cannot read the client's identity from %s: %s" % (path, type(e).__name__)) from e


class Dostoevsky:
    """Our client through the gateway (HTTP/1.1 keep-alive, a small connection pool). It needs the
    pooled client: an older one that opens a connection per call would be measured as something it
    is not, so the worker refuses to run with it."""

    def __init__(self, addr, token, workers):
        import dostoevsky_client  # PYTHONPATH=clients/python
        from dostoevsky_client import Client
        if not hasattr(Client, "close") or not hasattr(Client, "_take"):
            raise RuntimeError(
                "dostoevsky_client at %s has no connection pool (it predates the keep-alive client, PR 41); "
                "refusing to benchmark it" % os.path.dirname(os.path.abspath(dostoevsky_client.__file__)))
        self.client_name = own_client_name(dostoevsky_client.__file__)
        self.client_build = build_id(dostoevsky_client.__file__)
        self._c = Client("http://" + addr, token)

    def publish(self, data):
        return self._c.publish(TOPIC, data).offset

    def read(self, offset):
        rec = self._c.read(TOPIC, 0, offset)
        if rec is None:
            raise LookupError(f"offset {offset} is past the end")
        return rec.value

    def close(self):
        self._c.close()


class Native:
    """The synchronous socket client has one reader. Give each worker its own connection."""
    def __init__(self, addr, token, workers):
        import queue
        import dostoevsky_client
        from dostoevsky_client.native import NativeClient, ConnectionLost
        self.client_name = own_client_name(dostoevsky_client.__file__)
        self.client_build = build_id(dostoevsky_client.__file__)
        self.connection_lost = ConnectionLost
        host, port = addr.rsplit(":", 1)
        self.clients = []
        self.available = queue.LifoQueue()
        try:
            for _ in range(workers):
                client = NativeClient((host, int(port)), token)
                self.clients.append(client)
                self.available.put(client)
        except BaseException:
            self.close()
            raise

    def publish(self, data, msg_id=""):
        client = self.available.get()
        try:
            return client.publish(TOPIC, data, id=msg_id).offset
        except self.connection_lost as exc:
            if exc.sent:
                raise AmbiguousOutcome("connection ended after submission") from exc
            raise
        finally:
            self.available.put(client)

    def publish_many(self, values):
        """Pipelined on one connection: the client holds back only when the server's window is full."""
        client = self.clients[0]
        pending = [client.publish_nowait(TOPIC, value) for value in values]
        return [request.result().offset for request in pending]

    def read(self, offset):
        record = self.clients[0].read(TOPIC, 0, offset)
        if record is None:
            raise LookupError("offset is past the end")
        return record.value

    @property
    def scan_way(self):
        """How scan reads, when it differs from one request per record: only a client with read_batch."""
        return "batch500" if hasattr(self.clients[0], "read_batch") else None

    def scan(self, offsets):
        """The values at these offsets, which ascend. In batches of up to 500 where the client has read_batch."""
        if not self.scan_way:
            yield from map(self.read, offsets)
            return
        done = 0
        while done < len(offsets):
            records = self.clients[0].read_batch(TOPIC, 0, offsets[done], min(500, len(offsets) - done))
            if not records:
                raise LookupError("the partition ended early")
            for record in records:
                if record.offset != offsets[done]:
                    raise LookupError(f"offset {record.offset} is not the one expected")
                done += 1
                yield record.value

    def close(self):
        for client in self.clients:
            client.close()


class Kafka:
    """confluent-kafka (librdkafka): acks=all, no retries, no idempotence, one message per batch."""

    def __init__(self, addr, token, workers, identified=False):
        from confluent_kafka import Consumer, Producer, TopicPartition  # noqa: F401
        import confluent_kafka
        # The package and the librdkafka it bundles: the wheel's native half is part of what is measured.
        self.client_name = _version("confluent-kafka") + "+librdkafka-" + confluent_kafka.libversion()[0]
        self._addr = addr
        self._p = Producer({
            "bootstrap.servers": addr, "acks": "all", "enable.idempotence": identified, "retries": 3 if identified else 0,
            "linger.ms": 0, "batch.num.messages": 1, "queue.buffering.max.messages": 100000,
        })
        self.delivery_timeout = 60.0
        self._timed_out = False
        self._stop = threading.Event()
        self._poller = threading.Thread(target=self._poll, daemon=True)
        self._poller.start()
        self._consumer = None
        self._loaded = {}
        self._batcher = None

    def _poll(self):
        while not self._stop.is_set():
            self._p.poll(0.02)

    def publish(self, data, msg_id=None):
        done, box = threading.Event(), []
        abandoned = threading.Event()

        def delivered(err, msg):
            if abandoned.is_set():  # reported after we stopped waiting: it is not counted, whatever it says
                return
            box.append((err, msg))
            done.set()

        self._p.produce(TOPIC, value=data, key=msg_id, on_delivery=delivered)
        if not done.wait(self.delivery_timeout):
            abandoned.set()
            self._timed_out = True  # the message may still be queued: close() purges instead of flushing it
            # No answer in time: the broker may have stored it. The run stops as failed and says "ambiguous".
            raise AmbiguousOutcome("no delivery report before the deadline")
        err, msg = box[0]
        if err is not None:
            raise RuntimeError("delivery failed")  # librdkafka's text is not copied into receipts
        return msg.offset()

    def publish_many(self, values):
        """A second producer, allowed to batch: the one publish() uses sends one message per batch."""
        from confluent_kafka import Producer
        if self._batcher is None:
            self._batcher = Producer({
                "bootstrap.servers": self._addr, "acks": "all", "enable.idempotence": False, "retries": 0,
                "linger.ms": 5, "batch.num.messages": len(values), "queue.buffering.max.messages": 100000,
            })
        reports = [None] * len(values)
        for n, value in enumerate(values):
            self._batcher.produce(TOPIC, value=value,
                                  on_delivery=lambda err, msg, n=n: reports.__setitem__(n, (err, msg.offset())))
        if self._batcher.flush(self.delivery_timeout):
            self._batcher.purge()
            raise AmbiguousOutcome("no delivery report before the deadline")
        if any(report is None or report[0] is not None for report in reports):
            raise RuntimeError("delivery failed")
        return [offset for _, offset in reports]

    def read(self, offset):
        import time
        from confluent_kafka import Consumer, TopicPartition
        if self._consumer is None:
            self._consumer = Consumer({"bootstrap.servers": self._addr, "group.id": "verify", "enable.auto.commit": False,
                                       "auto.offset.reset": "earliest"})
            self._consumer.assign([TopicPartition(TOPIC, 0, 0)])
        deadline = time.monotonic() + 60
        while offset not in self._loaded:
            for m in self._consumer.consume(500, 1.0):
                if m.error():
                    raise RuntimeError(str(m.error()))
                self._loaded[m.offset()] = m.value()
            if time.monotonic() > deadline:
                raise TimeoutError(f"offset {offset} not found within the verification deadline")
        return self._loaded.pop(offset)

    def close(self):
        self._stop.set()
        if self._consumer is not None:
            self._consumer.close()
        if self._timed_out:
            # A delivery wait timed out: whatever is still queued or in flight was not counted and must
            # not be delivered or waited for now. Drop it, then give the library a short, bounded moment.
            self._p.purge()
            self._p.flush(2)
        else:
            self._p.flush(10)


class Nats:
    """nats-py (asyncio) driven from threads: each producer thread blocks on its own JetStream publish."""

    def __init__(self, addr, token, workers):
        import nats
        from nats.js import api
        self.client_name = _version("nats-py")
        self._loop = asyncio.new_event_loop()
        threading.Thread(target=self._loop.run_forever, daemon=True).start()
        self._nc = self._run(nats.connect(f"nats://{addr}", token=token, allow_reconnect=False, max_reconnect_attempts=0))
        self._js = self._nc.jetstream()
        self._run(self._js.add_stream(api.StreamConfig(name="EVENTS", subjects=[TOPIC], storage=api.StorageType.FILE, num_replicas=1)))

    def _run(self, coro, timeout=90):
        return asyncio.run_coroutine_threadsafe(coro, self._loop).result(timeout)

    def publish(self, data, msg_id=None):
        return self._run(self._js.publish(TOPIC, data, timeout=60, headers={"Nats-Msg-Id": msg_id} if msg_id else None)).seq

    def publish_many(self, values):
        """All sent before any answer is awaited, on the one connection."""
        async def send():
            return await asyncio.gather(*(self._js.publish(TOPIC, value, timeout=60) for value in values))

        return [ack.seq for ack in self._run(send())]

    def read(self, offset):
        return self._run(self._js.get_msg("EVENTS", seq=offset)).data

    def scan(self, offsets):
        """The values at these offsets, which ascend, fetched through a pull consumer."""
        from nats.js import api
        consumer = self._run(self._js.pull_subscribe(TOPIC, config=api.ConsumerConfig(ack_policy=api.AckPolicy.NONE)))
        found = {}
        try:
            for offset in offsets:
                while offset not in found:
                    for message in self._run(consumer.fetch(500, timeout=10)):
                        found[message.metadata.sequence.stream] = message.data
                yield found.pop(offset)
        finally:
            self._run(consumer.unsubscribe())

    def close(self):
        self._run(self._nc.close())
        self._loop.call_soon_threadsafe(self._loop.stop)


def pack_id(stream_id) -> int:
    """A stream ID is '<milliseconds>-<sequence>'; pack it into one integer offset as the Go harness does."""
    if isinstance(stream_id, bytes):
        stream_id = stream_id.decode()
    ms, seq = stream_id.split("-")
    if int(seq) >= 1 << 16:
        raise ValueError(f"stream id {stream_id}: sequence does not fit")
    return (int(ms) << 16) | int(seq)


def unpack_id(offset: int) -> str:
    return f"{offset >> 16}-{offset & 0xFFFF}"


class Redis:
    """redis-py: XADD on a stream, appendfsync always on the server, no client retries."""

    def __init__(self, addr, token, workers):
        import redis
        from redis.backoff import NoBackoff
        from redis.retry import Retry
        self.client_name = _version("redis")
        host, port = addr.rsplit(":", 1)
        pool = redis.ConnectionPool(host=host, port=int(port), password=token, max_connections=workers + 8,
                                    socket_timeout=60, socket_connect_timeout=10, retry=Retry(NoBackoff(), 0))
        self._r = redis.Redis(connection_pool=pool)

    def publish(self, data):
        return pack_id(self._r.xadd(TOPIC, {"d": data}))

    def publish_many(self, values):
        """One pipeline, not a transaction."""
        pipe = self._r.pipeline(transaction=False)
        for value in values:
            pipe.xadd(TOPIC, {"d": value})
        return [pack_id(stream_id) for stream_id in pipe.execute()]

    def read(self, offset):
        rows = self._r.xrange(TOPIC, unpack_id(offset), unpack_id(offset))
        if len(rows) != 1:
            raise LookupError(f"stream id {unpack_id(offset)}: {len(rows)} entries")
        return rows[0][1][b"d"]

    def scan(self, offsets):
        """The values at these offsets, which ascend and are the whole stream from the first, 500 to an XRANGE."""
        start, wanted = unpack_id(offsets[0]), iter(offsets)
        while rows := self._r.xrange(TOPIC, start, "+", count=500):
            for stream_id, fields in rows:
                offset = next(wanted, None)
                if offset != pack_id(stream_id):
                    raise LookupError(f"stream id {unpack_id(pack_id(stream_id))} is not the one expected")
                yield fields[b"d"]
            start = "(" + unpack_id(pack_id(rows[-1][0]))
        if next(wanted, None) is not None:
            raise LookupError("the stream ended early")

    def close(self):
        self._r.close()


ENGINES = {"native": Native, "dostoevsky": Dostoevsky, "kafka": Kafka, "nats": Nats, "redis": Redis}
