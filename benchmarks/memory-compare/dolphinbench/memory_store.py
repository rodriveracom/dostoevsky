"""Memory-store half of a DolphinBench harness for dostoevsky-mem.

Run against dostoevsky 0.6.0 by dry_run.py with a few invented messages; not yet on DolphinBench history.
It covers what the benchmark asks the harness to own about memory: one store
per persona, a durable checkpoint at freeze, and a verification that the saved
store still matches it. driver.py holds the agent loop and cost accounting.

The CLI contract is from rust/crates/dostoevsky-memory/README.md:
`dostoevsky mem snapshot --store DIR` prints `N:H`, where N counts stored events
and H chains SHA-256 over every event, so equal output means an identical log.
"""

import hashlib
import json
import re
import subprocess
from pathlib import Path

SNAPSHOT = re.compile(r"^(\d+):([0-9a-f]{64})$")


class MemoryStores:
    def __init__(self, dostoevsky_bin, root):
        self.bin = str(dostoevsky_bin)
        self.root = Path(root)

    def store_dir(self, persona):
        # A separate empty store per persona, as the benchmark requires.
        if not re.fullmatch(r"[A-Za-z0-9._-]+", persona) or persona in {".", ".."}:
            raise ValueError(f"unsafe persona name: {persona!r}")
        return self.root / persona

    def _run(self, *args):
        done = subprocess.run([self.bin, *args], capture_output=True, text=True, check=False)
        if done.returncode != 0:
            raise RuntimeError(f"dostoevsky {' '.join(args)} exited {done.returncode}: {done.stderr.strip()}")
        return done.stdout

    def ingest_message(self, persona, index, date, text):
        """Store one dated history message with `mem put`.

        ID rule from the README (read, not yet run): four components of
        [A-Za-z0-9._-] then the lowercase SHA-256 of the file bytes. The
        components here are dolphinbench / persona / date / msg. `index` (1-based
        position in the history) is the source order, so replaying the same
        history is idempotent."""
        store = self.store_dir(persona)  # refuses an unsafe name before any path is built from it
        if index < 1:
            raise ValueError("source order starts at 1")
        if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", date):
            raise ValueError(f"date must be YYYY-MM-DD: {date!r}")
        data = text.encode("utf-8")
        if len(data) > 1_000_000:
            raise ValueError("the CLI accepts files up to 1,000,000 bytes")
        digest = hashlib.sha256(data).hexdigest()
        incoming = self.root / "incoming"
        incoming.mkdir(parents=True, exist_ok=True)
        path = incoming / f"{persona}-{index}.txt"
        path.write_bytes(data)
        record_id = f"dolphinbench/{persona}/{date}/msg/{digest}"
        self._run("mem", "put", record_id, digest, str(path), "--order", str(index),
                  "--repo-path", f"{persona}/{date}/{index}.txt", "--store", str(store))
        return f"{record_id}/{index}"

    def _order_for(self, persona, interaction_id):
        """Source order per interaction, kept beside the store so a resumed run
        reuses the order and `mem put` stays idempotent (same ID and order)."""
        self.store_dir(persona)
        path = self.root / f"{persona}.orders.json"
        orders = json.loads(path.read_text()) if path.exists() else {}
        if interaction_id not in orders:
            orders[interaction_id] = len(orders) + 1
            self.root.mkdir(parents=True, exist_ok=True)
            tmp = path.with_suffix(".tmp")
            tmp.write_text(json.dumps(orders, sort_keys=True))
            tmp.replace(path)
        return orders[interaction_id]

    def ingest_interaction(self, request):
        """Store a DolphinBench ingestion Interaction (harness/adapter.py).
        `narrative_time` is ISO-8601, so its first ten characters are the date.
        Only valid in phase "ingestion": test conversations must never write."""
        if request.phase != "ingestion":
            raise RuntimeError("memory is read-only outside ingestion")
        order = self._order_for(request.persona, request.interaction_id)
        return self.ingest_message(request.persona, order, request.narrative_time[:10], request.dated_message)

    def snapshot(self, persona):
        out = self._run("mem", "snapshot", "--store", str(self.store_dir(persona))).strip()
        m = SNAPSHOT.match(out)
        if not m:
            raise RuntimeError(f"unexpected snapshot output: {out!r}")
        return {"events": int(m.group(1)), "chain_sha256": m.group(2)}

    def freeze(self, persona):
        """Writes are acknowledged durable by the CLI before it returns, so there
        is no background processing to wait for; rebuild the index so tests never
        write, then record the checkpoint."""
        self._run("mem", "reindex", "--store", str(self.store_dir(persona)))
        checkpoint = {"store": "dostoevsky-mem", **self.snapshot(persona)}
        # Beside the store, never inside it: the store directory is dedicated to the store.
        self.root.mkdir(parents=True, exist_ok=True)
        path = self.root / f"{persona}.checkpoint.json"
        path.write_text(json.dumps(checkpoint, sort_keys=True))
        return checkpoint

    def verify_checkpoint(self, persona, checkpoint):
        now = self.snapshot(persona)
        if checkpoint.get("store") != "dostoevsky-mem":
            raise RuntimeError("checkpoint is for another memory system")
        if now["events"] != checkpoint["events"] or now["chain_sha256"] != checkpoint["chain_sha256"]:
            raise RuntimeError(f"memory for {persona} changed since freeze: {now} != {checkpoint}")

    def mcp_server(self, persona):
        """The read-only server the agent gets during tests (it never writes)."""
        return {"command": self.bin, "args": ["mem", "mcp", "--store", str(self.store_dir(persona))]}
