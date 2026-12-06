import asyncio
import time

import pytest

from resilience import ResilienceTimeoutError, with_timeout


async def test_returns_result_when_fast_enough():
    async def f():
        return 7

    assert await with_timeout(f, 1.0) == 7


async def test_no_timeout_means_no_limit():
    async def f():
        await asyncio.sleep(0.02)
        return "done"

    assert await with_timeout(f, None) == "done"


async def test_raises_clear_error_and_does_not_wait_for_the_callee():
    async def hang():
        await asyncio.sleep(10)

    start = time.perf_counter()
    with pytest.raises(ResilienceTimeoutError, match="payments.*0.05s") as info:
        await with_timeout(hang, 0.05, name="payments")
    assert time.perf_counter() - start < 1.0
    assert info.value.scope == "attempt" and info.value.timeout == 0.05
    assert isinstance(info.value, TimeoutError)


async def test_callee_is_cancelled_and_cleans_up():
    events = []

    async def work():
        try:
            events.append("started")
            await asyncio.sleep(10)
        finally:
            await asyncio.sleep(0)  # async cleanup must be allowed to run
            events.append("cleaned up")

    with pytest.raises(ResilienceTimeoutError):
        await with_timeout(work, 0.05)
    assert events == ["started", "cleaned up"]


async def test_on_timeout_callback_fires_once():
    hits = []

    async def hang():
        await asyncio.sleep(10)

    with pytest.raises(ResilienceTimeoutError):
        await with_timeout(hang, 0.02, on_timeout=lambda: hits.append(1))
    assert hits == [1]


async def test_callees_own_timeout_error_is_not_misreported():
    async def f():
        raise TimeoutError("upstream said so")

    with pytest.raises(TimeoutError, match="upstream said so") as info:
        await with_timeout(f, 5.0)
    assert not isinstance(info.value, ResilienceTimeoutError)


async def test_outer_cancellation_still_propagates():
    async def hang():
        await asyncio.sleep(10)

    task = asyncio.create_task(with_timeout(hang, 5.0))
    await asyncio.sleep(0.01)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
