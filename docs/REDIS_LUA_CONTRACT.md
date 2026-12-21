# Fluxera Redis Lua Contract Draft

Status: Draft v0.1

Last Updated: 2026-07-20

## 1. Scope

This document defines the first draft of Redis Lua contracts for:

- enqueue-time deduplication
- delayed-message replacement
- queue-registry maintenance
- terminal delivery acknowledgement and payload cleanup
- idempotency acquisition
- lease heartbeat
- success commit
- retry release

The goal is atomicity and predictable semantics, not minimal script count.

## 2. Redis Data Model

Fluxera should use a message registry model for Redis-backed dedupe and idempotency.

### 2.1 Core Keys

- `namespace:stream:{queue}` -> stream of `message_id`
- `namespace:delayed:{queue}` -> zset of `message_id` scored by due timestamp
- `namespace:message:{message_id}` -> encoded message payload
- `namespace:message_ref:{message_id}` -> number of live transport entries for the payload
- `namespace:registry:queues` -> set of queues known to runtime discovery
- `namespace:dead:{queue}` -> dead-letter list

### 2.2 Dedupe Keys

- `namespace:dedupe:{queue}:{actor}:{dedupe_id}`

Value:

- the owning `message_id`

TTL:

- no TTL for `simple`
- explicit TTL for `throttle`
- explicit TTL for `debounce`

### 2.3 Idempotency Keys

- `namespace:idem:{actor}:{idempotency_key}`

Suggested storage type:

- Redis hash

Suggested fields:

- `status`
- `owner`
- `fence`
- `message_id`
- `attempt`
- `started_at_ms`
- `heartbeat_at_ms`
- `lease_deadline_ms`
- `completed_at_ms`
- `result_ref`
- `result_digest`

## 3. Script Design Rules

- every script is idempotent with respect to retries from the same caller
- return values are machine-readable tuples, not ad hoc strings
- ownership-sensitive scripts require both `owner` and `fence`
- scripts never delete a key unless the caller proves ownership or the stored lease is stale
- ownership-sensitive dedupe and idempotency transitions remain separate from transport ACK

## 4. Contract: `enqueue_or_deduplicate.lua`

### Purpose

Atomically decide whether to:

- enqueue immediately
- schedule for delay
- suppress as duplicate
- replace an older delayed message in debounce mode

### Required Keys

1. `message_key_prefix`
2. `stream_key`
3. `delayed_key`
4. `dedupe_key`
5. `queue_registry_key`
6. `message_ref_key_prefix`

### Required Args

1. `message_id`
2. `encoded_message`
3. `now_ms`
4. `deliver_at_ms`
5. `mode` (`none`, `simple`, `throttle`, `debounce`)
6. `ttl_ms`
7. `extend` (`0` or `1`)
8. `replace` (`0` or `1`)
9. `message_ttl_ms`
10. `queue_name`

### Return Contract

```text
["enqueued", message_id]
["scheduled", message_id]
["deduplicated", existing_message_id]
["replaced", new_message_id, old_message_id]
["error", reason]
```

### Semantics

#### `mode = none`

- add `queue_name` to `queue_registry_key`
- write `message_key` and increment `message_ref`
- if `deliver_at_ms <= now_ms`, append `message_id` to `stream`
- otherwise add `message_id` to `delayed`

#### `mode = simple`

- if `dedupe_key` exists, return `deduplicated`
- otherwise set `dedupe_key = message_id`
- write `message_key` and increment `message_ref`
- enqueue or schedule the message

#### `mode = throttle`

- if `SET dedupe_key message_id NX PX ttl_ms` fails, return `deduplicated`
- otherwise write `message_key`, increment `message_ref`, and enqueue or schedule

#### `mode = debounce`

Rules:

- must be used with delayed delivery
- `replace` must be true
- if `dedupe_key` does not exist, set it to `message_id` with TTL and schedule new delayed message
- if `dedupe_key` points to an existing delayed owner, remove the old `message_id` from `delayed`, release its payload reference, store the new message, update the key, and return `replaced`
- if the dedupe key exists but the pointed message is not in `delayed`, treat it as stale and overwrite it with the new delayed owner
- if `extend` is true, refresh TTL on every replacement
- if `extend` is false, preserve remaining TTL

When replacing a delayed owner, decrement its payload reference and delete the
payload only when no transport reference remains. If a pre-reference-count
payload is encountered during a rolling upgrade, initialize one legacy
reference before adding the new one.

### Related Contract: `acknowledge_delivery.lua`

Since 0.3.1, settlement first checks the exact PEL entry's consumer name and
acquisition generation (delivery count). A mismatch returns `0` without any
writes. The internal wrapper accepts `keys` and `args` as documented by the
call in `_RedisConsumer._settle`; actor and message APIs are unchanged.

An owned settlement atomically enqueues its retry successor or persists its
dead-letter record, then runs `XACK` and `XDEL`, releases the old payload
reference, and releases terminal simple/debounce deduplication ownership.
Successful settlement returns `1`. Retry increments the successor reference
before releasing the previous reference and preserves the deduplication key.
No check/enqueue/ACK round-trip gap exists for Redis `Broker.retry_delivery`.

After a response is lost, resubmission fails the ownership check instead of
enqueuing a second successor. Callers must treat this as an uncertain outcome;
external outcome callbacks are not a durable completion mechanism.

### Related contracts: acquisition and renewal

`claim_deliveries.lua` scans expired pending entries, excluding this consumer's
active acquisitions before mutation. It captures the generation in the same
Lua call as `XCLAIM`. Normal claims increment the generation. New `XREADGROUP >`
entries start at generation `1`.

`renew_deliveries.lua` checks each `(transport_id, generation)` and consumer
name, renews only matching entries using `XCLAIM ... JUSTID`, and returns the
accepted pairs. `JUSTID` preserves the counter on Redis 6.2 and 7.4; returning
both values prevents an old A→B→A acquisition from being mistaken for the new
one in a mixed renewal batch. `check_delivery.lua` performs a read-only guard
before executing queued work. The guard is an optimization: since 0.3.3, when it
fails with a transport error or a failover reply the attempt runs anyway,
because settlement and renewal check the same fence again.

If the `acknowledge_delivery.lua` call itself fails with a transport error
(connection error, timeout, or cancellation), its outcome is unknown. A
failover, loading or memory-pressure reply (`BUSY`, `LOADING`, `MASTERDOWN`,
`READONLY`, `OOM`, `TRYAGAIN`, `CLUSTERDOWN`) refuses the script before its first
write, so it did not commit. In both cases the consumer stops excluding that
acquisition locally, so `claim_deliveries.lua` reclaims it once its lease expires
(generation + 1) and the failed attempt can no longer settle it. Without this, a
consumer that kept running would exclude the entry forever, leaving it pending
and holding its deduplication key until the consumer was replaced. Other errors
(a script bug, a wrong key type) keep the exclusion: a redelivery would fail the
same way and rerun the actor every lease.

`delete_consumer_if_idle.lua` runs on `close(forget=True)`. It checks `XPENDING`
for the consumer and runs `XGROUP DELCONSUMER` only when the consumer owns no
entries, returning `1` when it ran `DELCONSUMER` (also when the consumer did not
exist) and `0` when it kept the consumer or found no stream or group. `DELCONSUMER` drops the consumer's PEL rows, after which nobody can
reclaim them, so a consumer that still owns an unsettled entry is kept.

These contracts require that operators do not reset delivery counters with
`RETRYCOUNT` or recreate consumer groups while attempts remain active. Old
0.3.0 consumers do not obey the fence: drain and stop them before relying on
the guarantee. See the README's upgrade procedure.

## 5. Contract: `remove_dedupe_key_if_owner.lua`

### Purpose

Remove a dedupe key only if the caller still owns it.

### Required Keys

1. `dedupe_key`

### Required Args

1. `message_id`

### Return Contract

```text
[1]  -- removed
[0]  -- not removed
```

### Semantics

- compare stored value to `message_id`
- delete only on exact match

This script is used on terminal success, terminal failure, or manual dedupe release.

## 6. Contract: `idem_begin.lua`

### Purpose

Acquire or inspect the idempotency state before execution starts.

### Required Keys

1. `idempotency_key`

### Required Args

1. `owner`
2. `message_id`
3. `attempt`
4. `now_ms`
5. `lease_ms`

### Return Contract

```text
["acquired", fence_token, lease_deadline_ms]
["stolen", fence_token, lease_deadline_ms, previous_owner]
["completed", fence_token, completed_at_ms, result_ref, result_digest]
["busy", fence_token, lease_deadline_ms, current_owner]
["error", reason]
```

### Semantics

#### Missing key

- initialize hash as `running`
- set `owner`
- set `fence = 1`
- set `message_id`, `attempt`, `started_at_ms`, `heartbeat_at_ms`, `lease_deadline_ms`
- return `acquired`

#### Existing `status = completed`

- return `completed` with stored result metadata

#### Existing `status = running` and same `owner`

- refresh heartbeat and lease
- return `acquired`

#### Existing `status = running` and different owner, lease still live

- return `busy`

#### Existing `status = running` and lease expired

- increment `fence`
- replace `owner`
- overwrite `message_id`, `attempt`, `heartbeat_at_ms`, `lease_deadline_ms`
- return `stolen`

## 7. Contract: `idem_heartbeat.lua`

### Purpose

Renew the logical execution lease while the handler is still running.

### Required Keys

1. `idempotency_key`

### Required Args

1. `owner`
2. `fence_token`
3. `now_ms`
4. `lease_ms`

### Return Contract

```text
["ok", lease_deadline_ms]
["missing"]
["owner_mismatch", current_owner, current_fence]
["not_running", status]
```

### Semantics

- only succeeds when `status = running` and both `owner` and `fence` match
- updates `heartbeat_at_ms` and `lease_deadline_ms`

## 8. Contract: `idem_commit.lua`

### Purpose

Transition a running idempotency record into `completed`.

### Required Keys

1. `idempotency_key`

### Required Args

1. `owner`
2. `fence_token`
3. `now_ms`
4. `ttl_ms`
5. `result_ref`
6. `result_digest`

### Return Contract

```text
["ok", completed_at_ms]
["missing"]
["owner_mismatch", current_owner, current_fence]
["not_running", status]
```

### Semantics

- requires matching `owner` and `fence`
- set `status = completed`
- clear `owner`
- keep `fence`
- set `completed_at_ms`, `result_ref`, `result_digest`
- apply `PEXPIRE ttl_ms`

### Important Crash Property

If the worker crashes after `idem_commit` but before broker ack:

- the message may be redelivered
- `idem_begin` will return `completed`
- the runtime should short-circuit execution and only ack

This is the main reason commit must happen before broker ack.

## 9. Contract: `idem_release.lua`

### Purpose

Release a running idempotency record after a retryable failure when the runtime decides the next attempt may start immediately.

### Required Keys

1. `idempotency_key`

### Required Args

1. `owner`
2. `fence_token`

### Return Contract

```text
["released"]
["missing"]
["owner_mismatch", current_owner, current_fence]
["not_running", status]
```

### Semantics

- delete the key only when `status = running` and ownership matches
- do not release a completed record

### Warning

This script is not a magical safety switch. If the handler already performed an external side effect before failure, releasing the key may allow a duplicate effect on retry. This is only safe when the external sink is also idempotent.

## 10. Optional Later Contract: `idem_fail_terminal.lua`

This is intentionally deferred.

Possible future use:

- preserve a durable failed state for explicit operator inspection
- suppress hot duplicate retries for unrecoverable business conflicts

It should not be part of v1 because it complicates retry semantics and user expectations.

## 11. Runtime Sequence Diagrams

### 11.1 Normal Success

1. worker receives delivery
2. worker runs `idem_begin`
3. result = `acquired`
4. handler runs and heartbeats broker lease plus idempotency lease
5. worker runs `idem_commit`
6. worker acks broker delivery
7. worker runs `remove_dedupe_key_if_owner` when needed

### 11.2 Crash After Commit Before Ack

1. handler finishes
2. worker runs `idem_commit`
3. worker crashes before ack
4. broker redelivers message
5. next worker runs `idem_begin`
6. result = `completed`
7. next worker skips handler and only acks

### 11.3 Crash Before Commit

1. handler performs side effect
2. worker crashes before `idem_commit`
3. broker redelivers
4. next worker sees stale or missing running record and acquires or steals
5. handler may run again

This case is why external sink cooperation is still required for effectively-once effects.

## 12. Error Codes

Lua scripts should keep return values structured and reserve actual Redis script errors for malformed input only.

Suggested malformed-input reasons:

- `invalid_mode`
- `debounce_requires_delay`
- `replace_requires_debounce`
- `missing_ttl`
- `bad_fence_token`

## 13. Implementation Notes

- script registration should be lazy and versioned by filename hash
- Python wrappers should convert tuple responses into typed dataclasses
- every script wrapper should be benchmarked because these paths sit directly on enqueue or execution admission
- message registry cleanup must happen on terminal ack, dead-letter, or replaced-delay removal

## 14. Final Position

Fluxera should implement dedupe and idempotency as first-class Redis contracts, not as ad hoc runtime conditionals scattered around the broker and worker. That keeps the semantics explicit, testable, and benchmarkable.
