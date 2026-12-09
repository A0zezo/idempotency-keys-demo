# idempotency-keys-demo

Idempotency keys for write endpoints, in memory, in the shape payment APIs use them: the client
sends a key with the request, the server stores the first response for that key, replays it for
retries, rejects the same key with a different payload, and refuses a duplicate while the first
call is still running.

## Layout

```
idem/store.py       IdempotencyStore, payload fingerprint, in-flight guard, TTL expiry
tests/test_store.py 9 tests, including a threaded in-flight case and TTL expiry with an injected clock
demo.py             the scenarios whose output is below
```

## Run it

```
pip install -r requirements.txt
python demo.py
python -m pytest -q
```

## Real output

`python demo.py`:

```
== client retries the same request 3 times (network flakiness)
  attempt 1: replayed=False response={'charge_id': 'ch_001', 'amount': 49}
  attempt 2: replayed=True  response={'charge_id': 'ch_001', 'amount': 49}
  attempt 3: replayed=True  response={'charge_id': 'ch_001', 'amount': 49}
  gateway calls: 1

== same key, different amount
  rejected: key 'order-9001' was used with a different payload
  gateway calls: 1

== concurrent duplicate while the first call is still running
  second call: key 'order-9002' is still in flight
  after the first call finishes: {'keys': 1, 'done': 1, 'replays': 0}

== a failed attempt does not burn the key
  first attempt raised: TimeoutError('gateway timeout')
  key still free: True
  retry: replayed=False response={'charge_id': 'ch_002', 'amount': 12}

== keys expire after the TTL
  after 61 s: replayed=False response={'charge_id': 'ch_002', 'amount': 7} gateway calls=2

== counters
  store.stats() = {'keys': 2, 'done': 2, 'replays': 2}
```

`python -m pytest -q`:

```
9 passed in 0.01s
```

## What the numbers say

- Three client retries with the same key reach the payment gateway once. Attempts 2 and 3 come back
  as `replayed=True` with the original `charge_id`.
- Reusing the key with a different amount raises `IdempotencyConflict` and the gateway is not
  called again.
- A duplicate that arrives while the first call is still running raises `InFlight` instead of
  starting a second charge.
- A failed attempt removes the key, so the retry after a gateway timeout runs normally instead of
  returning the failure forever.
- After the 60 s TTL the key is gone and the same request is treated as new.

## Limits

- In memory and per process. A real deployment needs a shared store (Redis or a table with a unique
  constraint on the key) and a lock so two processes cannot both claim the key.
- The payload fingerprint is a SHA-256 of the JSON with sorted keys, so a payload that changes only
  in an ignored field still conflicts.
- TTL expiry is checked lazily when the store is touched; there is no background sweep.
- No support for streaming responses, and a process crash mid-call leaves the key in flight until
  the TTL passes.
