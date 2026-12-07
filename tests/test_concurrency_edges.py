"""Edge cases for keyed concurrency and single-flight behavior."""

from __future__ import annotations

import asyncio
import unittest
from unittest.mock import patch

from _support import _AsyncValueMixin, _reject_task_creation

from flowcoord.async_concurrency import (
    AsyncKeyedConcurrencyLimiter,
    AsyncKeyedRateLimiter,
    AsyncSingleFlight,
)
from flowcoord.observability import OperationStats


class AsyncCoordinationEdgeTests(unittest.IsolatedAsyncioTestCase, _AsyncValueMixin):
    async def test_limiter_close_drains_acquisitions_without_joining_callers(self):
        for limiter in (AsyncKeyedConcurrencyLimiter(1), AsyncKeyedRateLimiter(0.1, burst=1)):
            with self.subTest(limiter=type(limiter).__name__):
                self.assertTrue(
                    limiter.try_acquire("key")
                    if isinstance(limiter, AsyncKeyedRateLimiter)
                    else limiter.acquire_nowait("key")
                )
                rejected = asyncio.Event()
                close_finished = asyncio.Event()

                async def wait_and_recover():
                    with self.assertRaisesRegex(RuntimeError, "closed"):
                        if isinstance(limiter, AsyncKeyedRateLimiter):
                            await limiter.acquire("key")
                        else:
                            async with limiter.acquire("key"):
                                self.fail("closed limiter granted a permit")
                    rejected.set()
                    await close_finished.wait()

                caller = asyncio.create_task(wait_and_recover())
                await asyncio.sleep(0)
                self.assertEqual(limiter.stats().waiters, 1)
                closing = asyncio.create_task(limiter.aclose())
                try:
                    await asyncio.wait_for(rejected.wait(), timeout=2)
                    done, _ = await asyncio.wait({closing}, timeout=1)
                    self.assertIn(closing, done, "close waited for the caller's unrelated work")
                    self.assertFalse(caller.done())
                    self.assertEqual(limiter.stats().waiters, 0)
                finally:
                    close_finished.set()
                    await asyncio.gather(closing, caller)
                    if isinstance(limiter, AsyncKeyedConcurrencyLimiter):
                        await limiter.release("key")

    async def test_observer_failure_does_not_leak_a_permit(self):
        class BrokenObserver(OperationStats):
            def record(self, *args, **kwargs):
                raise OSError("observer failed")

        limiter = AsyncKeyedConcurrencyLimiter(1, observer=BrokenObserver())
        with self.assertRaisesRegex(OSError, "observer failed"):
            async with limiter.acquire("key"):
                self.fail("observer failed before the permit body")
        self.assertEqual(limiter.stats().active, 0)
        self.assertTrue(limiter.acquire_nowait("key"))
        await limiter.release("key")
        await limiter.aclose()

    async def test_permit_reentry_is_rejected_while_acquisition_is_pending(self):
        limiter = AsyncKeyedConcurrencyLimiter(1)
        async with limiter.acquire("key"):
            permit = limiter.acquire("key")
            pending = asyncio.create_task(permit.__aenter__())
            await asyncio.sleep(0)
            try:
                self.assertEqual(limiter.stats().waiters, 1)
                with self.assertRaisesRegex(RuntimeError, "only be entered once"):
                    await asyncio.wait_for(permit.__aenter__(), timeout=1)
            finally:
                pending.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await pending
        async with permit:
            self.assertEqual(limiter.stats().active, 1)
        await limiter.aclose()

    async def test_limiter_nowait_per_key_and_rate_key_capacity_pruning(self):
        limiter = AsyncKeyedConcurrencyLimiter[str](1)
        self.assertTrue(limiter.acquire_nowait("a"))
        self.assertTrue(limiter.acquire_nowait("b"))
        self.assertFalse(limiter.acquire_nowait("a"))
        self.assertEqual(limiter.key_stats("a").active, 1)
        await limiter.release("a")
        await limiter.release("b")
        await limiter.aclose()
        self.assertFalse(limiter.acquire_nowait("closed"))

        rate = AsyncKeyedRateLimiter[str](rate=100, period=0.1, burst=1, max_keys=1)
        loop = asyncio.get_running_loop()
        with patch.object(loop, "time", return_value=loop.time()):
            self.assertTrue(rate.try_acquire("a"))
            with self.assertRaises(RuntimeError):
                rate.try_acquire("b")
        await asyncio.sleep(0.02)
        self.assertTrue(rate.try_acquire("b"))
        self.assertGreaterEqual(rate.available("b"), 0)
        await asyncio.sleep(0.02)
        self.assertEqual(rate.prune(), 1)
        await rate.aclose()
        self.assertFalse(rate.try_acquire("closed"))

    async def test_single_flight_failure_is_shared_then_retried(self):
        flight = AsyncSingleFlight[str]()
        started = asyncio.Event()
        release = asyncio.Event()
        calls = 0

        async def fail_once():
            nonlocal calls
            calls += 1
            started.set()
            await release.wait()
            raise OSError("shared")

        first = asyncio.create_task(flight.run("key", fail_once))
        await started.wait()
        second = asyncio.create_task(flight.run("key", fail_once))
        await asyncio.sleep(0)
        release.set()
        for task in (first, second):
            with self.assertRaisesRegex(OSError, "shared"):
                await task
        self.assertEqual(calls, 1)
        self.assertEqual(flight.stats().active, 0)
        self.assertEqual(await flight.run("key", lambda: self._value(7)), 7)

    async def test_single_flight_closes_coroutine_when_task_creation_fails(self):
        flight = AsyncSingleFlight[str]()
        loop = asyncio.get_running_loop()
        rejected = []
        reject_task = _reject_task_creation(rejected)

        async def factory():
            return "ready"

        with patch.object(loop, "create_task", side_effect=reject_task):
            with self.assertRaisesRegex(RuntimeError, "creation rejected"):
                await flight.run("key", factory)

        self.assertEqual(len(rejected), 1)
        self.assertIsNone(rejected[0].cr_frame)
        self.assertEqual(flight.stats().active, 0)
        self.assertEqual(await flight.run("key", factory), "ready")
        await flight.aclose()
