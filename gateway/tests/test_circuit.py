import asyncio
import os
import unittest
import uuid

from redis.asyncio import Redis

from circuit import CIRCUIT_STATE_KEY, CircuitBreaker


class CircuitBreakerTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.redis = Redis.from_url(
            os.getenv("REDIS_URL", "redis://localhost:6379/0"),
            decode_responses=True,
        )
        await self.redis.ping()
        self.backend = f"circuit-test://{uuid.uuid4().hex}"

    async def asyncTearDown(self) -> None:
        await self.redis.hdel(
            CIRCUIT_STATE_KEY,
            f"state:{self.backend}",
            f"failures:{self.backend}",
            f"open_until_ms:{self.backend}",
            f"probe_token:{self.backend}",
        )
        await self.redis.aclose()

    async def test_threshold_cooldown_and_single_half_open_probe(self) -> None:
        breaker = CircuitBreaker(self.redis, failure_threshold=2, cooldown_seconds=1)

        first = await breaker.try_acquire(self.backend)
        self.assertIsNotNone(first)
        await first.fail()
        self.assertEqual(await breaker.eligible_backends((self.backend,)), (self.backend,))

        second = await breaker.try_acquire(self.backend)
        self.assertIsNotNone(second)
        await second.fail()
        self.assertEqual(await breaker.eligible_backends((self.backend,)), ())

        await asyncio.sleep(1.05)
        self.assertEqual(await breaker.eligible_backends((self.backend,)), (self.backend,))

        probe_attempts = await asyncio.gather(
            *(breaker.try_acquire(self.backend) for _ in range(8))
        )
        probes = [lease for lease in probe_attempts if lease is not None]
        self.assertEqual(len(probes), 1)
        probe = probes[0]
        await probe.succeed()

        self.assertEqual(await breaker.eligible_backends((self.backend,)), (self.backend,))
        self.assertIsNotNone(await breaker.try_acquire(self.backend))

    async def test_failed_half_open_probe_reopens_circuit(self) -> None:
        breaker = CircuitBreaker(self.redis, failure_threshold=1, cooldown_seconds=1)

        request = await breaker.try_acquire(self.backend)
        self.assertIsNotNone(request)
        await request.fail()
        await asyncio.sleep(1.05)

        probe = await breaker.try_acquire(self.backend)
        self.assertIsNotNone(probe)
        await probe.fail()

        self.assertEqual(await breaker.eligible_backends((self.backend,)), ())

    async def test_abandoned_half_open_probe_reopens_circuit(self) -> None:
        breaker = CircuitBreaker(self.redis, failure_threshold=1, cooldown_seconds=1)

        request = await breaker.try_acquire(self.backend)
        self.assertIsNotNone(request)
        await request.fail()
        await asyncio.sleep(1.05)

        probe = await breaker.try_acquire(self.backend)
        self.assertIsNotNone(probe)
        await probe.abandon()

        self.assertEqual(await breaker.eligible_backends((self.backend,)), ())

    async def test_success_resets_consecutive_failures(self) -> None:
        breaker = CircuitBreaker(self.redis, failure_threshold=2, cooldown_seconds=1)

        failed_request = await breaker.try_acquire(self.backend)
        self.assertIsNotNone(failed_request)
        await failed_request.fail()

        successful_request = await breaker.try_acquire(self.backend)
        self.assertIsNotNone(successful_request)
        await successful_request.succeed()

        next_failed_request = await breaker.try_acquire(self.backend)
        self.assertIsNotNone(next_failed_request)
        await next_failed_request.fail()
        self.assertEqual(await breaker.eligible_backends((self.backend,)), (self.backend,))


if __name__ == "__main__":
    unittest.main()
