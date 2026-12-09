"""Idempotency keys for write endpoints, in memory, with fingerprint checks.

The shape is the one payment APIs use: the client sends a key, the server
stores the first response for that key, replays it for retries with the same
payload, and rejects a reused key with a different payload.
"""
from __future__ import annotations

import hashlib
import json
import threading
import time
from dataclasses import dataclass, field


class IdempotencyConflict(RuntimeError):
    """Same key, different request payload."""


class InFlight(RuntimeError):
    """A request with this key is still running."""


def fingerprint(payload) -> str:
    """Stable hash of a request payload; dict key order does not matter."""
    blob = json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(blob.encode()).hexdigest()


@dataclass
class Record:
    key: str
    fingerprint: str
    status: str = "in_flight"          # in_flight | done
    response: object = None
    created_at: float = field(default_factory=time.time)
    completed_at: float | None = None
    hits: int = 0


class IdempotencyStore:
    def __init__(self, ttl_seconds: float = 24 * 3600, clock=time.time):
        self.ttl = ttl_seconds
        self.clock = clock
        self._records: dict[str, Record] = {}
        self._lock = threading.Lock()

    # ---------- housekeeping ----------
    def _purge(self):
        now = self.clock()
        expired = [k for k, r in self._records.items() if now - r.created_at > self.ttl]
        for k in expired:
            del self._records[k]
        return expired

    # ---------- main entry point ----------
    def execute(self, key: str, payload, handler):
        """Run handler(payload) once per key.

        Returns (response, replayed). Raises IdempotencyConflict when the key was
        used with a different payload, and InFlight when the first call has not
        finished yet.
        """
        if not key:
            raise ValueError("an idempotency key is required")
        fp = fingerprint(payload)
        with self._lock:
            self._purge()
            rec = self._records.get(key)
            if rec is None:
                rec = Record(key=key, fingerprint=fp, created_at=self.clock())
                self._records[key] = rec
                first = True
            else:
                if rec.fingerprint != fp:
                    raise IdempotencyConflict(
                        f"key {key!r} was used with a different payload")
                if rec.status == "in_flight":
                    raise InFlight(f"key {key!r} is still in flight")
                rec.hits += 1
                return rec.response, True
        if not first:
            raise AssertionError("unreachable")

        try:
            response = handler(payload)
        except Exception:
            # a failed attempt must not poison the key
            with self._lock:
                self._records.pop(key, None)
            raise
        with self._lock:
            rec.status = "done"
            rec.response = response
            rec.completed_at = self.clock()
        return response, False

    # ---------- introspection ----------
    def __len__(self):
        return len(self._records)

    def get(self, key):
        return self._records.get(key)

    def stats(self):
        done = [r for r in self._records.values() if r.status == "done"]
        return {
            "keys": len(self._records),
            "done": len(done),
            "replays": sum(r.hits for r in done),
        }
