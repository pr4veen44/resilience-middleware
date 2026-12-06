import asyncio
import random

import pytest

from resilience import Backoff, retry_async


def test_exponential_backoff_without_jitter():
    b = Backoff(base=0.1, factor=2.0, max_delay=1.0, jitter=False)
    assert [b.delay(n) for n in (1, 2, 3, 4, 5)] == [0.1, 0.2, 0.4, 0.8, 1.0]  # capped at max_delay


def test_jitter_stays_within_exponential_ceiling():
    b = Backoff(base=0.1, factor=2.0, max_delay=10.0, jitter=True)
    rng = random.Random(42)
    for n in (1, 2, 3, 6):
        ceiling = 0.1 * 2 ** (n - 1)
        samples = [b.delay(n, rng) for _ in range(200)]
        assert all(0 <= s <= ceiling for s in samples)
        assert len(set(samples)) > 100  # actually randomised


def test_huge_retry_number_does_not_overflow():
    assert Backoff(max_delay=5.0, jitter=False).delay(5000) == 5.0


class Recorder:
    def __init__(self):
        self.delays = []

    async def sleep(self, delay):
        self.delays.append(delay)


async def test_retries_until_success_with_backoff_delays():
    calls, rec = 0, Recorder()

    async def attempt():
        nonlocal calls
        calls += 1
        if calls < 3:
            raise ConnectionError
        return "ok"

    result = await retry_async(
        attempt,
        retries=5,
        should_retry=lambda e: True,
        backoff=Backoff(base=0.1, jitter=False),
        sleep=rec.sleep,
    )
    assert result == "ok" and calls == 3
    assert rec.delays == [0.1, 0.2]


async def test_raises_last_error_when_retries_exhausted():
    calls = 0

    async def attempt():
        nonlocal calls
        calls += 1
        raise ConnectionError(f"boom {calls}")

    with pytest.raises(ConnectionError, match="boom 3"):
        await retry_async(
            attempt, retries=2, should_retry=lambda e: True, backoff=Backoff(base=0), sleep=Recorder().sleep
        )
    assert calls == 3


async def test_non_retryable_error_is_raised_immediately():
    calls = 0

    async def attempt():
        nonlocal calls
        calls += 1
        raise ValueError

    with pytest.raises(ValueError):
        await retry_async(
            attempt,
            retries=5,
            should_retry=lambda e: isinstance(e, ConnectionError),
            backoff=Backoff(base=0),
            sleep=Recorder().sleep,
        )
    assert calls == 1


async def test_gives_up_when_backoff_would_outlast_the_budget():
    calls = 0

    async def attempt():
        nonlocal calls
        calls += 1
        raise ConnectionError

    with pytest.raises(ConnectionError):
        await retry_async(
            attempt,
            retries=5,
            should_retry=lambda e: True,
            backoff=Backoff(base=1.0, jitter=False),
            time_left=lambda: 0.5,
            sleep=Recorder().sleep,
        )
    assert calls == 1


async def test_cancellation_during_backoff_stops_retrying():
    calls = 0
    sleeping = asyncio.Event()

    async def attempt():
        nonlocal calls
        calls += 1
        raise ConnectionError

    async def slow_sleep(_):
        sleeping.set()
        await asyncio.sleep(10)

    task = asyncio.create_task(
        retry_async(attempt, retries=5, should_retry=lambda e: True, backoff=Backoff(base=1), sleep=slow_sleep)
    )
    await sleeping.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert calls == 1


async def test_cancellation_during_attempt_is_not_retried():
    calls = 0
    started = asyncio.Event()

    async def attempt():
        nonlocal calls
        calls += 1
        started.set()
        await asyncio.sleep(10)

    task = asyncio.create_task(
        retry_async(attempt, retries=5, should_retry=lambda e: True, backoff=Backoff(base=0))
    )
    await started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert calls == 1
