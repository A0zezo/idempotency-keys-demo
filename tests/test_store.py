import threading
import time

import pytest

from idem import IdempotencyConflict, IdempotencyStore, InFlight
from idem.store import fingerprint


class Charge:
    def __init__(self):
        self.calls = 0

    def __call__(self, payload):
        self.calls += 1
        return {"id": f"ch_{self.calls}", "amount": payload["amount"]}


def test_retry_with_same_key_runs_handler_once():
    store = IdempotencyStore()
    charge = Charge()
    r1, replayed1 = store.execute("k1", {"amount": 10}, charge)
    r2, replayed2 = store.execute("k1", {"amount": 10}, charge)
    assert charge.calls == 1
    assert r1 == r2
    assert replayed1 is False and replayed2 is True


def test_dict_key_order_does_not_change_the_fingerprint():
    store = IdempotencyStore()
    charge = Charge()
    store.execute("k1", {"amount": 10, "currency": "usd"}, charge)
    store.execute("k1", {"currency": "usd", "amount": 10}, charge)
    assert charge.calls == 1


def test_different_payload_with_same_key_conflicts():
    store = IdempotencyStore()
    charge = Charge()
    store.execute("k1", {"amount": 10}, charge)
    with pytest.raises(IdempotencyConflict):
        store.execute("k1", {"amount": 99}, charge)
    assert charge.calls == 1


def test_failure_does_not_poison_the_key():
    store = IdempotencyStore()

    def boom(payload):
        raise ValueError("gateway down")

    with pytest.raises(ValueError):
        store.execute("k1", {"amount": 10}, boom)
    assert store.get("k1") is None
    charge = Charge()
    out, replayed = store.execute("k1", {"amount": 10}, charge)
    assert replayed is False and out["id"] == "ch_1"


def test_in_flight_second_call_is_rejected():
    store = IdempotencyStore()
    started = threading.Event()
    release = threading.Event()

    def slow(payload):
        started.set()
        release.wait(2.0)
        return {"ok": True}

    results = {}

    def first():
        results["first"] = store.execute("k1", {"amount": 1}, slow)

    t = threading.Thread(target=first)
    t.start()
    started.wait(2.0)
    with pytest.raises(InFlight):
        store.execute("k1", {"amount": 1}, slow)
    release.set()
    t.join(2.0)
    assert results["first"][1] is False


def test_ttl_expiry_allows_the_key_to_be_used_again():
    now = [1000.0]
    store = IdempotencyStore(ttl_seconds=60, clock=lambda: now[0])
    charge = Charge()
    store.execute("k1", {"amount": 5}, charge)
    now[0] += 61
    out, replayed = store.execute("k1", {"amount": 5}, charge)
    assert replayed is False
    assert charge.calls == 2
    assert out["id"] == "ch_2"


def test_missing_key_is_rejected():
    store = IdempotencyStore()
    with pytest.raises(ValueError):
        store.execute("", {"amount": 1}, Charge())


def test_stats_counts_replays():
    store = IdempotencyStore()
    charge = Charge()
    for _ in range(4):
        store.execute("k1", {"amount": 1}, charge)
    assert store.stats() == {"keys": 1, "done": 1, "replays": 3}


def test_fingerprint_is_stable_and_payload_sensitive():
    assert fingerprint({"a": 1, "b": [1, 2]}) == fingerprint({"b": [1, 2], "a": 1})
    assert fingerprint({"a": 1}) != fingerprint({"a": 2})
