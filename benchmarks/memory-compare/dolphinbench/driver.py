"""DolphinBench harness for dostoevsky-mem: the five methods of docs/DRIVER_CONTRACT.md (dolphinbench 81cb6f8).

Only a scripted model is wired in, so nothing here can spend money. A real model is one function,
`model(messages, tools, settings) -> {"content", "tool_calls": [{"id", "name", "arguments"}], "usage": {"input_tokens",
"output_tokens"}}`, to be added once the configuration is chosen.

Each dated history message is stored before its conversation starts, so the store and the memory tool list exist
from the first message. During tests the agent gets the read-only memory server and nothing that writes.
`harness` and `examples` are DolphinBench's packages: run with its checkout on PYTHONPATH.
"""

import asyncio
import hashlib
import json
import platform
from importlib import metadata
from pathlib import Path

from mcp_stdio import Stdio
from memory_store import MemoryStores
from spend import Ledger

MAX_TURNS = 12
# The settings DolphinBench records that a caller may choose; the model and tools are filled in here.
CHOSEN = {"reasoning_effort", "temperature", "top_p", "max_tokens", "max_completion_tokens", "max_output_tokens",
          "context_length", "response_format", "stop", "seed", "parallel_tool_calls"}
OUTPUT_LIMITS = {"max_tokens", "max_completion_tokens", "max_output_tokens"}
SYSTEM = ("You are an assistant with simulated apps and a long-term memory of the user's earlier messages. "
          "Search the memory when the request depends on anything said before.")


def check_settings_bound(settings, prices, max_call_usd):
    """max_call_usd must cover a full context window in and a full output limit out, the most one call can bill at
    these prices, so long as context_length is the model's real window and the adapter sends the limit."""
    limits = OUTPUT_LIMITS & set(settings)
    if set(settings) - CHOSEN or len(limits) != 1:
        raise ValueError(f"model_settings must name exactly one output limit and only {sorted(CHOSEN)}")
    window, output = settings.get("context_length"), settings[limits.pop()]
    if any(type(n) is not int or n <= 0 for n in (window, output)):
        raise ValueError("context_length and the output limit must be positive integers")
    bound = (window * prices["input"] + output * prices["output"]) / 1e6
    if not max_call_usd >= bound:
        raise ValueError(f"max_call_usd {max_call_usd} is below ${bound:.6f}, the most one call can cost")


def _version(package):
    try:
        return metadata.version(package)
    except metadata.PackageNotFoundError:
        return None


class BenchmarkHarness:
    def __init__(self, options, work_dir, model=None):
        self.options = options
        self.work_dir = Path(work_dir)
        self.stores = MemoryStores(options["dostoevsky_bin"], self.work_dir / "memory")
        self.model = model
        self.settings = dict(options["model_settings"])
        check_settings_bound(self.settings, options["prices_usd_per_million"], options["max_call_usd"])
        self.ledger = Ledger(self.work_dir / "usage.jsonl", options["prices_usd_per_million"],
                             options["spend_cap_usd"], options["max_call_usd"])

    def identity(self):
        return {"memory": "dostoevsky-mem", "binary_sha256": hashlib.sha256(Path(self.stores.bin).read_bytes()).hexdigest(),
                "driver_tools": [], "spend_cap_usd": self.ledger.cap, "max_call_usd": self.ledger.max_call,
                "driver_sha256": {p.name: hashlib.sha256(p.read_bytes()).hexdigest()
                                  for p in sorted(Path(__file__).parent.glob("*.py"))},
                "python": platform.python_version(), "packages": {name: _version(name) for name in ("mcp", "pydantic", "PyYAML")},
                "model": self.options["model"], "model_settings": self.settings, "prices_usd_per_million": self.options["prices_usd_per_million"],
                "system_prompt": SYSTEM, "max_turns": MAX_TURNS}

    def run_interaction(self, request):
        from examples.mcp_connection import connect_apps  # needs DolphinBench's `mcp` package

        async def run():
            async with connect_apps(request.apps) as apps:
                return await self.run_agent(request, (await apps.list_tools()).tools, apps.call_tool)

        return asyncio.run(run())

    async def run_agent(self, request, tools, call_app):
        from harness.adapter import InteractionRecord

        if self.model is None:
            raise NotImplementedError("no model is configured: the configuration is not yet chosen")
        if request.phase == "ingestion":
            self.stores.ingest_interaction(request)
        server = self.stores.mcp_server(request.persona)
        with Stdio(server["command"], server["args"]) as memory:
            memory_tools = memory.request("tools/list")["tools"]
            offered = [{"name": t["name"], "description": t.get("description", ""), "parameters": t["inputSchema"]}
                       for t in memory_tools]
            offered += [{"name": t.name, "description": t.description or "", "parameters": t.inputSchema} for t in tools]
            names = {t["name"] for t in memory_tools}
            if names & {t.name for t in tools}:
                raise RuntimeError("an app tool has the same name as a memory tool")
            messages = [{"role": "system", "content": SYSTEM}, {"role": "user", "content": request.dated_message}]
            for _ in range(MAX_TURNS):
                call_id = self.ledger.open_call(phase=request.phase, persona=request.persona,
                                                interaction_id=request.interaction_id)
                reply = self.model(messages, offered, self.settings)  # if this raises, the call stays open: it may have been billed
                self.ledger.close_call(call_id, reply["usage"])
                answer = {"role": "assistant", "content": reply.get("content") or "", "usage": reply["usage"]}
                if reply.get("tool_calls"):
                    answer["tool_calls"] = reply["tool_calls"]
                messages.append(answer)
                if not reply.get("tool_calls"):
                    return InteractionRecord({"model": self.options["model"], **self.settings, "tools": offered}, messages)
                for call in reply["tool_calls"]:
                    if call["name"] in names:
                        result = memory.request("tools/call", {"name": call["name"], "arguments": call["arguments"]})
                    else:
                        result = await call_app(call["name"], call["arguments"])
                        result = result.model_dump(mode="json") if hasattr(result, "model_dump") else result
                    messages.append({"role": "tool", "tool_call_id": call["id"], "content": json.dumps(result)})
        raise RuntimeError(f"no final answer within {MAX_TURNS} turns")

    def freeze(self, persona):
        return self.stores.freeze(persona)

    def verify_checkpoint(self, persona, checkpoint):
        self.stores.verify_checkpoint(persona, checkpoint)

    def total_cost_usd(self, phase):
        return self.ledger.total(phase)
