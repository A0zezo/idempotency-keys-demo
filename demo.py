"""What the store does with retries, reused keys, concurrent calls and expiry."""
import threading

from idem import IdempotencyConflict, IdempotencyStore, InFlight


class Gateway:
    def __init__(self):
        self.charges = 0

    def charge(self, payload):
        self.charges += 1
        return {"charge_id": f"ch_{self.charges:03d}", "amount": payload["amount"]}


gw = Gateway()
store = IdempotencyStore()

print("== client retries the same request 3 times (network flakiness)")
for attempt in range(1, 4):
    response, replayed = store.execute("order-9001", {"amount": 49, "currency": "usd"}, gw.charge)
    print(f"  attempt {attempt}: replayed={replayed!s:<5} response={response}")
print(f"  gateway calls: {gw.charges}")

print()
print("== same key, different amount")
try:
    store.execute("order-9001", {"amount": 500, "currency": "usd"}, gw.charge)
except IdempotencyConflict as exc:
    print(f"  rejected: {exc}")
print(f"  gateway calls: {gw.charges}")

print()
print("== concurrent duplicate while the first call is still running")
slow_store = IdempotencyStore()
started = threading.Event()
release = threading.Event()


def slow_charge(payload):
    started.set()
    release.wait(5)
    return {"charge_id": "ch_slow", "amount": payload["amount"]}


def first_call():
    slow_store.execute("order-9002", {"amount": 49}, slow_charge)


worker = threading.Thread(target=first_call)
worker.start()
started.wait(5)
try:
    slow_store.execute("order-9002", {"amount": 49}, slow_charge)
except InFlight as exc:
    print(f"  second call: {exc}")
release.set()
worker.join(5)
print(f"  after the first call finishes: {slow_store.stats()}")

print()
print("== a failed attempt does not burn the key")


def boom(payload):
    raise TimeoutError("gateway timeout")


try:
    store.execute("order-9003", {"amount": 12}, boom)
except TimeoutError as exc:
    print(f"  first attempt raised: {exc!r}")
print(f"  key still free: {store.get('order-9003') is None}")
response, replayed = store.execute("order-9003", {"amount": 12}, gw.charge)
print(f"  retry: replayed={replayed} response={response}")

print()
print("== keys expire after the TTL")
now = [1000.0]
short = IdempotencyStore(ttl_seconds=60, clock=lambda: now[0])
gw2 = Gateway()
short.execute("order-9004", {"amount": 7}, gw2.charge)
now[0] += 61
response, replayed = short.execute("order-9004", {"amount": 7}, gw2.charge)
print(f"  after 61 s: replayed={replayed} response={response} gateway calls={gw2.charges}")

print()
print("== counters")
print(f"  store.stats() = {store.stats()}")
