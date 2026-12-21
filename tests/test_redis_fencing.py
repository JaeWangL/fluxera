"""Acquisition fencing against a real Redis server (no fakeredis Lua emulation)."""
from __future__ import annotations

import asyncio
import os
import unittest
from uuid import uuid4
from unittest.mock import AsyncMock, patch

import redis.asyncio as redis
from redis._parsers.base import BaseParser
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import ResponseError
from redis.exceptions import TimeoutError as RedisTimeoutError

import fluxera
from fluxera.errors import DeliveryOwnershipLost, RateLimitExceeded


class RedisFencingTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.url = os.environ.get("FLUXERA_REDIS_URL", "redis://127.0.0.1:6379/15")
        self.client = redis.from_url(self.url)
        try:
            await self.client.ping()
        except Exception as exc:
            await self.client.aclose()
            self.skipTest(f"Redis unavailable: {exc}")
        self.ns = f"fluxera-fencing-test-{uuid4().hex}"
        self.broker = fluxera.RedisBroker(self.url, namespace=self.ns, lease_seconds=1)
        self.a = await self.broker.open_consumer("q")
        self.b = await self.broker.open_consumer("q")
        self.stream = self.broker._stream_key("q")
        self.group = self.broker.group_name

    async def asyncTearDown(self):
        await self.a.close()
        await self.b.close()
        await self.broker.close()
        keys = [key async for key in self.client.scan_iter(match=self.ns + ":*")]
        if keys:
            await self.client.delete(*keys)
        await self.client.aclose()

    async def delivered(self, options=None):
        message = fluxera.Message(queue_name="q", actor_name="noop", options=options or {})
        await self.broker.send(message)
        return (await self.a.receive(limit=1, timeout=.1))[0]

    async def reclaim(self, delivery, target=None):
        target = target or self.b
        pending = (await self.client.xpending_range(self.stream, self.group,
                                                  delivery.transport_id, delivery.transport_id, 1))[0]
        await self.client.xclaim(self.stream, self.group, pending["consumer"], 0,
                                 [delivery.transport_id], idle=2000, justid=True)
        target.claim_cursor = "0-0"
        return (await target._claim_stale(limit=1))[0]

    async def assert_untouched(self, old, new):
        rows = await self.client.xpending_range(self.stream, self.group, "-", "+", 10)
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["consumer"].decode(), self.b.consumer_name)
        self.assertEqual(rows[0]["times_delivered"], new.metadata["redis_delivery_generation"])
        self.assertEqual(await self.client.xlen(self.stream), 1)
        self.assertTrue(await self.client.exists(self.broker._message_key(old.message_id)))
        self.assertEqual(await self.broker.get_dead_letter_records("q"), [])

    async def test_stale_ack_cannot_delete_new_owners_payload_or_dedupe(self):
        old = await self.delivered({"deduplication": {"id": "unique", "mode": "simple"}})
        new = await self.reclaim(old)
        with self.assertRaises(DeliveryOwnershipLost):
            await self.a.ack(old)
        await self.assert_untouched(old, new)
        self.assertEqual(await self.client.get(self.broker._dedupe_key("q", "noop", "unique")),
                         old.message_id.encode())
        await self.b.ack(new)

    async def test_stale_renewal_cannot_take_ownership_back(self):
        old = await self.delivered()
        new = await self.reclaim(old)
        with self.assertRaises(DeliveryOwnershipLost):
            await self.a.extend_lease(old, seconds=1)
        await self.assert_untouched(old, new)
        await self.b.ack(new)

    async def test_stale_reject_retry_and_defer_make_no_writes(self):
        for operation in ("reject", "requeue", "retry", "defer"):
            with self.subTest(operation=operation):
                old = await self.delivered()
                new = await self.reclaim(old)
                with self.assertRaises(DeliveryOwnershipLost):
                    if operation == "reject":
                        await self.a.reject(old)
                    elif operation == "requeue":
                        await self.a.reject(old, requeue=True)
                    else:
                        await self.broker.retry_delivery(
                            self.a, old, old.message.copy(options={"attempt": 9}),
                            delay=10 if operation == "defer" else None,
                        )
                await self.assert_untouched(old, new)
                self.assertEqual(await self.client.zcard(self.broker._delayed_key("q")), 0)
                self.assertNotIn("attempt", self.broker._decode_message(
                    await self.client.get(self.broker._message_key(old.message_id))).options)
                await self.b.ack(new)

    async def test_same_consumer_aba_is_fenced_by_acquisition_generation(self):
        old = await self.delivered()
        second = await self.reclaim(old)
        # An old coroutine survives while its consumer has a new acquisition.
        self.a.active_ids.discard(old.transport_id)
        third = await self.reclaim(second, self.a)
        self.assertGreater(third.metadata["redis_delivery_generation"],
                           old.metadata["redis_delivery_generation"])
        # A batched reply must identify the generation, not just the stream ID.
        results = await asyncio.gather(self.a.extend_lease(old, seconds=1),
                                       self.a.extend_lease(third, seconds=1), return_exceptions=True)
        self.assertIsInstance(results[0], DeliveryOwnershipLost)
        self.assertIsNone(results[1])
        with self.assertRaises(DeliveryOwnershipLost):
            await self.a.ack(old)
        self.assertIn(third.transport_id, self.a.active_ids)
        await self.a.close(forget=True)
        await self.a.ensure_ownership(third)
        await self.a.ack(third)

    async def test_self_reclamation_does_not_invalidate_queued_acquisitions(self):
        delivery = await self.delivered()
        await self.client.xclaim(self.stream, self.group, self.a.consumer_name, 0,
                                 [delivery.transport_id], idle=2000, justid=True)
        self.assertEqual(await self.a._claim_stale(limit=1), [])
        await self.a.ensure_ownership(delivery)
        await self.a.ack(delivery)

    async def test_deleted_pending_entry_does_not_starve_later_reclamation(self):
        ghost = await self.delivered()
        live = await self.delivered()
        await self.client.xclaim(self.stream, self.group, self.a.consumer_name, 0,
                                 [ghost.transport_id, live.transport_id], idle=2000, justid=True)
        await self.client.xdel(self.stream, ghost.transport_id)
        self.broker.pending_scan_size = 1
        # Redis 6.2 can retain the deleted PEL row; the cursor must pass it.
        self.assertEqual(await self.b._claim_stale(limit=1), [])
        reclaimed = await self.b._claim_stale(limit=1)
        self.assertEqual([item.transport_id for item in reclaimed], [live.transport_id])
        await self.b.ack(reclaimed[0])

    async def test_real_redis_acquisition_counter_and_batched_mixed_renewal(self):
        first = await self.delivered()
        second = await self.delivered()
        self.assertEqual(first.metadata["redis_delivery_generation"], 1)
        await self.a.extend_lease(first, seconds=1)
        current = (await self.client.xpending_range(self.stream, self.group,
                                                   first.transport_id, first.transport_id, 1))[0]
        self.assertEqual(current["times_delivered"], 1)
        new = await self.reclaim(first)
        self.assertEqual(new.metadata["redis_delivery_generation"], 2)
        results = await asyncio.gather(self.a.extend_lease(first, seconds=1),
                                       self.a.extend_lease(second, seconds=1), return_exceptions=True)
        self.assertIsInstance(results[0], DeliveryOwnershipLost)
        self.assertIsNone(results[1])
        await self.a.ack(second)
        await self.b.ack(new)

    async def test_retry_is_atomic_and_survives_a_lost_response_without_a_second_enqueue(self):
        delivery = await self.delivered()
        original = self.broker.scripts.acknowledge_delivery
        async def commit_then_disconnect(**kwargs):
            await original(**kwargs)
            raise ConnectionError("reply lost after commit")
        with patch.object(self.broker.scripts, "acknowledge_delivery", commit_then_disconnect):
            with self.assertRaises(ConnectionError):
                await self.broker.retry_delivery(self.a, delivery, delivery.message.copy(options={"attempt": 1}))
        with self.assertRaises(DeliveryOwnershipLost):
            await self.broker.retry_delivery(self.a, delivery, delivery.message.copy(options={"attempt": 1}))
        self.assertEqual(await self.client.xlen(self.stream), 1)
        successor = (await self.b.receive(limit=1, timeout=.1))[0]
        self.assertEqual(successor.options["attempt"], 1)
        self.assertEqual(await self.client.get(self.broker._message_ref_key(delivery.message_id)), b"1")
        await self.b.ack(successor)

    async def test_stale_worker_cannot_emit_outcomes_on_success_failure_or_defer(self):
        for outcome in ("success", "failure", "terminal_failure", "defer", "cancel"):
            with self.subTest(outcome=outcome):
                entered, finish = asyncio.Event(), asyncio.Event()
                callbacks = []
                async def callback(context):
                    callbacks.append(context)
                async def action():
                    entered.set()
                    await finish.wait()
                    if outcome in ("failure", "terminal_failure"):
                        raise ValueError("failed work")
                    if outcome == "defer":
                        raise RateLimitExceeded("busy")
                    if outcome == "cancel":
                        raise asyncio.CancelledError
                actor = fluxera.actor(broker=self.broker, actor_name="action_" + outcome, queue_name="q",
                                      max_retries=0 if outcome == "terminal_failure" else 1,
                                      min_backoff=0, on_success=callback, on_failure=callback,
                                      on_retry_scheduled=callback, on_retry_exhausted=callback,
                                      on_dead_lettered=callback)(action)
                worker = fluxera.Worker(self.broker, concurrency=1, process_concurrency=0)
                await worker.start()
                try:
                    # The heartbeat cannot renew while the simulated connection is down.
                    with patch.object(self.broker.scripts, "renew_deliveries", AsyncMock(side_effect=ConnectionError)):
                        message = await actor.send()
                        await asyncio.wait_for(entered.wait(), 3)
                        rows = await self.client.xpending_range(self.stream, self.group, "-", "+", 1)
                        transport_id = rows[0]["message_id"]
                        await self.client.xclaim(self.stream, self.group, rows[0]["consumer"], 0,
                                                 [transport_id], idle=2000, justid=True)
                        self.b.claim_cursor = "0-0"
                        new = (await self.b._claim_stale(limit=1))[0]
                        finish.set()
                        for _ in range(100):
                            if worker.records[message.message_id].finished_at_ms is not None:
                                break
                            await asyncio.sleep(.01)
                        self.assertEqual(worker.records[message.message_id].state, "ownership_lost")
                        self.assertEqual(callbacks, [])
                        self.assertEqual(await self.client.xlen(self.stream), 1)
                        self.assertEqual(await self.client.zcard(self.broker._delayed_key("q")), 0)
                        self.assertEqual(await self.broker.get_dead_letter_records("q"), [])
                        await self.b.ack(new)
                finally:
                    finish.set()
                    await worker.stop()
                # Worker.stop closes the broker; Redis clients reconnect safely.

    async def age(self, delivery, consumer):
        # Make the pending entry look older than the lease without changing its generation.
        await self.client.xclaim(self.stream, self.group, consumer.consumer_name, 0,
                                 [delivery.transport_id], idle=2000, justid=True)
        consumer.claim_cursor = "0-0"

    async def test_settlement_transport_failure_lets_the_same_consumer_reclaim(self):
        delivery = await self.delivered({"deduplication": {"id": "scan", "mode": "simple"}})
        dedupe_key = self.broker._dedupe_key("q", "noop", "scan")
        with patch.object(self.broker.scripts, "acknowledge_delivery",
                          AsyncMock(side_effect=RedisTimeoutError("Timeout connecting to server"))):
            with self.assertRaises(RedisTimeoutError):
                await self.a.ack(delivery)
        self.assertNotIn(delivery.transport_id, self.a.active_ids)
        self.assertEqual(await self.client.get(dedupe_key), delivery.message_id.encode())
        # Another consumer could always reclaim it; the one that failed to settle
        # used to exclude it forever, so check that consumer.
        await self.age(delivery, self.a)
        reclaimed = await self.a._claim_stale(limit=1)
        self.assertEqual([item.transport_id for item in reclaimed], [delivery.transport_id])
        self.assertEqual(reclaimed[0].metadata["redis_delivery_generation"], 2)
        with self.assertRaises(DeliveryOwnershipLost):
            await self.a.ack(delivery)
        await self.a.ack(reclaimed[0])
        self.assertIsNone(await self.client.get(dedupe_key))
        self.assertEqual(await self.client.xlen(self.stream), 0)

    async def test_close_keeps_a_consumer_that_still_owns_pending_entries(self):
        delivery = await self.delivered()
        with patch.object(self.broker.scripts, "acknowledge_delivery",
                          AsyncMock(side_effect=RedisConnectionError("Connection reset"))):
            with self.assertRaises(RedisConnectionError):
                await self.a.ack(delivery)
        self.assertEqual(self.a.active_ids, set())
        # A reconnect or shutdown closes the consumer with forget=True. Deleting it
        # would drop its PEL row and lose the message.
        await self.a.close(forget=True)
        rows = await self.client.xpending_range(self.stream, self.group, "-", "+", 10)
        self.assertEqual([(row["message_id"].decode(), row["consumer"].decode()) for row in rows],
                         [(delivery.transport_id, self.a.consumer_name)])
        new = await self.reclaim(delivery)
        await self.b.ack(new)
        # A consumer that owns nothing is still deleted.
        await self.b.close(forget=True)
        names = {row["name"].decode() for row in await self.client.xinfo_consumers(self.stream, self.group)}
        self.assertNotIn(self.b.consumer_name, names)

    async def test_failover_replies_let_the_same_consumer_reclaim(self):
        # Parse the replies as the installed redis-py does: 5.x returns BUSY, MASTERDOWN,
        # TRYAGAIN and CLUSTERDOWN as a plain ResponseError, 7.x as subclasses.
        replies = [
            "BUSY Redis is busy running a script. You can only call SCRIPT KILL or SHUTDOWN NOSAVE.",
            "MASTERDOWN Link with MASTER is down and replica-serve-stale-data is set to 'no'.",
            "READONLY You can't write against a read only replica.",
            "OOM command not allowed when used memory > 'maxmemory'.",
            "TRYAGAIN Multiple keys request during rehashing of slot",
            "CLUSTERDOWN The cluster is down",
        ]
        for reply in replies:
            with self.subTest(reply=reply.split(" ", 1)[0]):
                error = BaseParser.parse_error(reply)
                delivery = await self.delivered()
                with patch.object(self.broker.scripts, "acknowledge_delivery", AsyncMock(side_effect=error)):
                    with self.assertRaises(ResponseError):
                        await self.a.ack(delivery)
                self.assertNotIn(delivery.transport_id, self.a.active_ids)
                await self.age(delivery, self.a)
                reclaimed = await self.a._claim_stale(limit=1)
                self.assertEqual([item.transport_id for item in reclaimed], [delivery.transport_id])
                await self.a.ack(reclaimed[0])

    async def test_deterministic_settlement_error_keeps_the_acquisition_excluded(self):
        delivery = await self.delivered()
        with patch.object(self.broker.scripts, "acknowledge_delivery",
                          AsyncMock(side_effect=ResponseError("ERR Error running script"))):
            with self.assertRaises(ResponseError):
                await self.a.ack(delivery)
        # Redelivering would hit the same error again; stay stuck and visible instead.
        self.assertIn(delivery.transport_id, self.a.active_ids)
        await self.age(delivery, self.a)
        self.assertEqual(await self.a._claim_stale(limit=1), [])
        await self.a.ack(delivery)

    async def test_worker_redelivers_a_success_whose_settlement_hit_a_redis_outage(self):
        # Reproduces the incident: the actor succeeds, Redis stays unreachable for two
        # settlements, and the worker keeps running.
        # 0.3.3부터 ack 오류는 실패 처리로 넘기지 않으므로, 두 번의 ack 실패마다 회수되어 세 번째 실행에서 정산된다.
        runs = []
        rerun = asyncio.Event()

        async def scan():
            runs.append(len(runs) + 1)
            if len(runs) == 3:
                rerun.set()

        actor = fluxera.actor(broker=self.broker, actor_name="scan", queue_name="q", max_retries=0)(scan)
        original = self.broker.scripts.acknowledge_delivery
        outage = {"calls_left": 2}

        async def flaky(**kwargs):
            if outage["calls_left"]:
                outage["calls_left"] -= 1
                raise RedisTimeoutError("Timeout connecting to server")
            return await original(**kwargs)

        dedupe_key = self.broker._dedupe_key("q", "scan", "periodic-scan")
        worker = fluxera.Worker(self.broker, concurrency=1, process_concurrency=0)
        with patch.object(self.broker.scripts, "acknowledge_delivery", flaky):
            await worker.start()
            try:
                await actor.send_with_options(deduplication={"id": "periodic-scan", "mode": "simple"})
                await asyncio.wait_for(rerun.wait(), 10)
                for _ in range(100):
                    if await self.client.xlen(self.stream) == 0:
                        break
                    await asyncio.sleep(.05)
                self.assertEqual(outage["calls_left"], 0)
                self.assertEqual(runs, [1, 2, 3])
                self.assertEqual(await self.client.xlen(self.stream), 0)
                self.assertIsNone(await self.client.get(dedupe_key))
                self.assertEqual(await self.broker.get_dead_letter_records("q"), [])
            finally:
                await worker.stop()

    async def test_pre_run_check_ignores_a_transient_redis_error(self):
        # 실행 전 확인은 최적화일 뿐이고 정산이 펜스를 지킨다. 일시 오류는 실행을 막지 않는다.
        delivery = await self.delivered()
        for error in (RedisTimeoutError("Timeout reading from socket"),
                      RedisConnectionError("Connection reset by peer"),
                      BaseParser.parse_error("LOADING Redis is loading the dataset in memory")):
            with self.subTest(error=type(error).__name__):
                with patch.object(self.broker.scripts, "check_delivery", AsyncMock(side_effect=error)):
                    await self.a.ensure_ownership(delivery)
        # 결정적 오류와 취소는 그대로 올린다.
        for error in (ResponseError("ERR Error running script"), asyncio.CancelledError()):
            with self.subTest(error=type(error).__name__):
                with patch.object(self.broker.scripts, "check_delivery", AsyncMock(side_effect=error)):
                    with self.assertRaises(type(error)):
                        await self.a.ensure_ownership(delivery)
        await self.a.ack(delivery)

    async def run_worker_with_flaky_script(self, script_name, *, until_runs):
        # 지정한 Lua 호출만 한 번 일시 오류를 낸 뒤 Redis가 곧바로 회복되는 상황을 만든다.
        runs, callbacks = [], []
        done = asyncio.Event()

        async def scan():
            runs.append(len(runs) + 1)
            if len(runs) == until_runs:
                done.set()

        async def callback(context):
            callbacks.append(context.event)

        actor = fluxera.actor(broker=self.broker, actor_name="scan", queue_name="q", max_retries=0,
                              on_failure=callback, on_dead_lettered=callback)(scan)
        original = getattr(self.broker.scripts, script_name)
        outage = {"calls_left": 1}

        async def flaky(**kwargs):
            if outage["calls_left"]:
                outage["calls_left"] -= 1
                raise RedisTimeoutError("Timeout reading from socket")
            return await original(**kwargs)

        dedupe_key = self.broker._dedupe_key("q", "scan", "periodic-scan")
        worker = fluxera.Worker(self.broker, concurrency=1, process_concurrency=0)
        with patch.object(self.broker.scripts, script_name, flaky):
            await worker.start()
            try:
                await actor.send_with_options(deduplication={"id": "periodic-scan", "mode": "simple"})
                await asyncio.wait_for(done.wait(), 10)
                for _ in range(100):
                    if await self.client.xlen(self.stream) == 0:
                        break
                    await asyncio.sleep(.05)
                self.assertEqual(outage["calls_left"], 0)
                self.assertEqual(await self.client.xlen(self.stream), 0)
                self.assertIsNone(await self.client.get(dedupe_key))
                self.assertEqual(await self.broker.get_dead_letter_records("q"), [])
                self.assertEqual(callbacks, [])
                return runs
            finally:
                await worker.stop()

    async def test_worker_runs_a_task_whose_pre_run_check_hit_a_redis_blip(self):
        # 0.3.2: 확인 중 오류 한 번으로 한 번도 실행하지 않은 max_retries=0 작업이 DLQ로 갔다.
        runs = await self.run_worker_with_flaky_script("check_delivery", until_runs=1)
        await asyncio.sleep(.2)
        self.assertEqual(runs, [1])

    async def test_worker_reclaims_a_success_whose_ack_hit_a_redis_blip(self):
        # 0.3.2: ack 오류를 실행 실패로 보고 reject했고, Redis가 곧 회복되면 성공한 작업이 DLQ로 갔다.
        runs = await self.run_worker_with_flaky_script("acknowledge_delivery", until_runs=2)
        self.assertEqual(runs, [1, 2])
