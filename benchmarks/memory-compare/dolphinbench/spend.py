"""Durable spend ledger with a cap.

A line is written before each provider call and another when its usage is known. A call with no second line may have
been billed: it holds `max_call_usd` against the cap, and no phase total is reported until it is reconciled by
appending `{"id": ..., "input_tokens": ..., "output_tokens": ...}` from the provider's billing records.

The first line holds the prices, cap and per-call bound. A ledger is never read or added to under different ones."""

import contextlib
import fcntl
import json
import math
import os
import uuid
from pathlib import Path


class SpendRefused(RuntimeError):
    pass


def _money(value, name):
    if type(value) not in (int, float) or not math.isfinite(value) or value <= 0:
        raise SpendRefused(f"{name} must be a positive number, not {value!r}")
    return float(value)


class Ledger:
    def __init__(self, path, prices, cap_usd, max_call_usd):
        self.path = Path(path)
        self.price = {k: _money(prices.get(k), f"the {k} price") for k in ("input", "output")}
        self.cap = _money(cap_usd, "spend_cap_usd")
        self.max_call = _money(max_call_usd, "max_call_usd")

    def cost(self, usage):
        """Refuses counts it cannot price, including token kinds (such as cache reads) that have no price here."""
        if not isinstance(usage, dict) or set(usage) != {"input_tokens", "output_tokens"}:
            raise SpendRefused(f"usage must give exactly input_tokens and output_tokens: {usage!r}")
        if any(type(n) is not int or n < 0 for n in usage.values()):
            raise SpendRefused(f"token counts must be non-negative integers: {usage!r}")
        return (usage["input_tokens"] * self.price["input"] + usage["output_tokens"] * self.price["output"]) / 1e6

    def _config(self):
        return {"prices_usd_per_million": self.price, "spend_cap_usd": self.cap, "max_call_usd": self.max_call}

    def _calls(self):
        """{id: (call line, usage or None)}"""
        calls = {}
        if self.path.exists():
            lines = self.path.read_text(encoding="utf-8").splitlines()
            if lines and json.loads(lines[0]) != self._config():
                raise SpendRefused(f"{self.path} was started with {lines[0]}, not {json.dumps(self._config())}")
            for line in lines[1:]:
                row = json.loads(line)
                if "phase" in row:
                    calls[row["id"]] = (row, None)
                else:
                    ident = row.pop("id")
                    if ident not in calls or calls[ident][1] is not None:  # a second usage line would replace a charge
                        raise SpendRefused(f"{self.path}: usage for {ident}, which is not an open call")
                    calls[ident] = (calls[ident][0], row)
        return calls

    def _append(self, row):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with open(self.path, "a", encoding="utf-8") as fh:
            fh.write(json.dumps(row) + "\n")
            fh.flush()
            os.fsync(fh.fileno())

    @contextlib.contextmanager
    def _locked(self):
        """One reservation at a time, across processes."""
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with open(f"{self.path}.lock", "a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            yield

    def open_call(self, **where):
        """Call before the provider is called. Refuses if one more worst-case call could pass the cap."""
        with self._locked():
            held = sum(self.max_call if usage is None else self.cost(usage) for _, usage in self._calls().values())
            if held + self.max_call > self.cap:
                raise SpendRefused(f"spend cap: ${held:.4f} spent or held, one more call of ${self.max_call} passes ${self.cap}")
            if not self.path.exists() or not self.path.stat().st_size:
                self._append(self._config())
            ident = uuid.uuid4().hex
            self._append({"id": ident, **where})
            return ident

    def close_call(self, ident, usage):
        cost = self.cost(usage)
        with self._locked():
            calls = self._calls()  # also refuses a ledger started under another configuration
            if ident not in calls or calls[ident][1] is not None:
                raise SpendRefused(f"no open call {ident}")
            self._append({"id": ident, **usage})
        if cost > self.max_call:
            raise SpendRefused(f"a call cost ${cost:.4f}, above max_call_usd ${self.max_call}: raise it before going on")

    def total(self, phase):
        mine = [usage for call, usage in self._calls().values() if call["phase"] == phase]
        if not mine:
            raise SpendRefused(f"no usage recorded for phase {phase!r}")
        unknown = sum(usage is None for usage in mine)
        if unknown:
            raise SpendRefused(f"{unknown} provider calls in {phase!r} have no recorded usage; reconcile them first")
        return sum(self.cost(usage) for usage in mine)
