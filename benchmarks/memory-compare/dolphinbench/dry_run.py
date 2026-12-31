#!/usr/bin/env python3
"""No-spend check of the driver against a real dostoevsky binary, with a scripted model and one scripted app.

Usage: PYTHONPATH=DOLPHINBENCH_DIR dry_run.py DOSTOEVSKY_BIN EMPTY_DIR

It stores two invented messages, freezes, verifies, answers one test from memory, validates each conversation with
DolphinBench's own `check_messages`, and checks the store did not change during the test. Not a score."""

import asyncio
import json
import sys
from pathlib import Path
from types import SimpleNamespace

from driver import BenchmarkHarness
from harness.adapter import Interaction
from harness.submission import check_messages, check_settings

APP = SimpleNamespace(name="notes_add", description="Add a note", inputSchema={"type": "object"})


def scripted(*calls):
    """A model that makes these tool calls in turn, then answers."""
    queue = list(calls)

    def model(messages, tools, settings):
        usage = {"input_tokens": 100, "output_tokens": 10}
        if queue:
            name, arguments = queue.pop(0)
            return {"tool_calls": [{"id": f"call-{len(queue)}", "name": name, "arguments": arguments}], "usage": usage}
        return {"content": "done", "usage": usage}

    return model


async def call_app(name, arguments):
    return {"ok": True}


def main(binary, root):
    root = Path(root)
    if any(root.iterdir()):
        raise SystemExit(f"{root} is not empty")
    options = {"dostoevsky_bin": str(Path(binary).resolve()), "model": "scripted",
               "prices_usd_per_million": {"input": 1.0, "output": 1.0},
               "model_settings": {"context_length": 8000, "max_output_tokens": 256, "temperature": 0}, "spend_cap_usd": 1.0, "max_call_usd": 0.01}
    harness = BenchmarkHarness(options, root)

    def run(phase, number, text, *calls):
        harness.model = scripted(*calls)
        request = Interaction("morgan", phase, f"dry-{number}", text, "2026-01-0%d" % number + "T09:00:00", {}, root)
        record = asyncio.run(harness.run_agent(request, [APP], call_app))
        check_messages(record.messages, request.interaction_id)
        check_settings(record.settings, request.interaction_id)
        return record

    run("ingestion", 1, "I bought a red bicycle.")
    run("ingestion", 2, "The dentist moved to Friday.")
    checkpoint = harness.freeze("morgan")
    harness.verify_checkpoint("morgan", checkpoint)
    record = run("tests", 3, "What colour is my bicycle?", ("mem_search", {"terms": ["bicycle"]}), ("notes_add", {}))
    hit = json.loads(json.loads(next(m["content"] for m in record.messages if m["role"] == "tool"))["content"][0]["text"])["results"][0]
    if "offset" not in hit:
        raise SystemExit("the search hit has no offset: build dostoevsky from main at or after 86867810")
    record = run("tests", 4, "Read it back.", ("mem_fetch_slice", {"offsets": [hit["offset"]]}))
    fetched = json.loads(json.loads(next(m["content"] for m in record.messages if m["role"] == "tool"))["content"][0]["text"])
    text = fetched["items"][0]["content"]
    if "I bought a red bicycle." not in text:
        raise SystemExit(f"the stored message did not come back: {text[:300]}")
    harness.verify_checkpoint("morgan", checkpoint)
    print(json.dumps({"ok": True, "binary_sha256": harness.identity()["binary_sha256"], "events": checkpoint["events"],
                      "cost_usd": {p: harness.total_cost_usd(p) for p in ("ingestion", "tests")}, "read_back": text}))


if __name__ == "__main__":
    if len(sys.argv) != 3:
        raise SystemExit(__doc__)
    main(*sys.argv[1:])
