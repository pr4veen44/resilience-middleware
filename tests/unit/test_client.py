import asyncio
import random
import time

import pytest
from pydantic import ValidationError

from resilience import (
    CircuitOpenError,
    Fallback,
    Policy,
    Resilient,
    ResilienceTimeoutError,
    State,
)

FAST = dict(backoff_base=0.001, jitter=False)


class Flaky:
    """Async callable that fails the first ``failures`` times."""

    def __init__(self, failures=0, exc=ConnectionError):
        self.failures, self.exc, self.calls = failures, exc, 0

    async def __call__(self, value="ok"):
        self.calls += 1
        if self.calls <= self.failures:
            raise self.exc(f"failure {self.calls}")
        return value


# ------------------------------------------------------------------ basics / policy
async def test_successful_call_returns_result_and_counts():
    r = Resilient("svc")
    assert await r.call(Flaky(), "hello") == "hello"
    m = r.metrics
    assert (m.requests, m.successes, m.failures) == (1, 1, 0)


async def test_kwargs_are_passed_through():
    async def f(a, *, b):
        return a + b

    assert await Resilient("svc").call(f, 1, b=2) == 3


def test_policy_validation():
    with pytest.raises(ValidationError):
        Policy(retries=-1)
    with pytest.raises(ValidationError):
        Policy(timeout=0)
    with pytest.raises(ValidationError):
        Policy(retry_on=("not a class",))
    with pytest.raises(ValidationError):
        Policy(unknown_option=1)
    with pytest.raises(ValidationError):
        Policy(backoff_factor=0.5)


async def test_non_awaitable_target_is_rejected_clearly():
    with pytest.raises(TypeError, match="async function"):
        await Resilient("svc").call(lambda: 1)


# ------------------------------------------------------------------ retries
async def test_non_idempotent_calls_are_not_retried_by_default():
    f = Flaky(failures=1)
    r = Resilient("svc", Policy(retries=3, **FAST))
    with pytest.raises(ConnectionError):
        await r.call(f)
    assert f.calls == 1 and r.metrics.retries == 0


async def test_idempotent_calls_are_retried_until_success():
    f = Flaky(failures=2)
    r = Resilient("svc", Policy(retries=3, idempotent=True, **FAST))
    assert await r.call(f) == "ok"
    assert f.calls == 3 and r.metrics.retries == 2 and r.metrics.successes == 1


async def test_original_error_is_raised_when_retries_run_out():
    f = Flaky(failures=99)
    r = Resilient("svc", Policy(retries=2, idempotent=True, circuit_breaker_threshold=None, **FAST))
    with pytest.raises(ConnectionError, match="failure 3"):
        await r.call(f)
    assert f.calls == 3 and r.metrics.failures == 1


async def test_only_configured_exceptions_are_retried():
    f = Flaky(failures=5, exc=ValueError)
    r = Resilient("svc", Policy(retries=3, idempotent=True, retry_on=(ConnectionError,), **FAST))
    with pytest.raises(ValueError):
        await r.call(f)
    assert f.calls == 1


async def test_backoff_delays_use_injected_sleep_and_rng():
    delays = []

    async def fake_sleep(d):
        delays.append(d)

    f = Flaky(failures=3)
    r = Resilient(
        "svc",
        Policy(retries=3, idempotent=True, backoff_base=0.1, jitter=False),
        sleep=fake_sleep,
        rng=random.Random(0),
    )
    await r.call(f)
    assert delays == [0.1, 0.2, 0.4]


async def test_per_call_decorator_can_opt_in_to_retries():
    f = Flaky(failures=1)
    r = Resilient("svc", Policy(retries=2, **FAST))  # idempotent defaults to False
    protected = r.protect(f, idempotent=True)
    assert await protected() == "ok" and f.calls == 2


# ------------------------------------------------------------------ timeouts
async def test_attempt_timeout_is_retried():
    calls = 0

    async def sometimes_hangs():
        nonlocal calls
        calls += 1
        if calls == 1:
            await asyncio.sleep(10)
        return "recovered"

    r = Resilient("svc", Policy(timeout=2, attempt_timeout=0.05, retries=2, idempotent=True, **FAST))
    assert await r.call(sometimes_hangs) == "recovered"
    assert r.metrics.timeouts == 1 and r.metrics.retries == 1


async def test_overall_timeout_bounds_total_time_across_retries():
    async def hang():
        await asyncio.sleep(10)

    r = Resilient(
        "svc",
        Policy(timeout=0.3, attempt_timeout=0.1, retries=50, idempotent=True, circuit_breaker_threshold=None,
               backoff_base=0.01, jitter=False),
    )
    start = time.perf_counter()
    with pytest.raises(ResilienceTimeoutError):
        await r.call(hang)
    assert time.perf_counter() - start < 0.6  # nowhere near 50 retries x 0.1s


async def test_overall_timeout_without_attempt_timeout_still_cancels_the_call():
    cleaned = []

    async def hang():
        try:
            await asyncio.sleep(10)
        finally:
            cleaned.append(True)

    r = Resilient("svc", Policy(timeout=0.05))
    with pytest.raises(ResilienceTimeoutError) as info:
        await r.call(hang)
    assert info.value.scope == "overall" and cleaned == [True]


async def test_hanging_dependency_still_opens_the_circuit():
    async def hang():
        await asyncio.sleep(10)

    r = Resilient("svc", Policy(timeout=0.05, circuit_breaker_threshold=2))
    for _ in range(2):
        with pytest.raises(ResilienceTimeoutError):
            await r.call(hang)
    assert r.breaker.state is State.OPEN
    with pytest.raises(CircuitOpenError):
        await r.call(hang)


# ------------------------------------------------------------------ circuit breaker integration
async def test_circuit_opens_then_rejects_without_calling_dependency():
    f = Flaky(failures=99)
    r = Resilient("svc", Policy(circuit_breaker_threshold=3))
    for _ in range(3):
        with pytest.raises(ConnectionError):
            await r.call(f)
    assert r.breaker.state is State.OPEN
    with pytest.raises(CircuitOpenError):
        await r.call(f)
    assert f.calls == 3
    assert r.metrics.rejections == 1 and r.metrics.transitions == {"closed->open": 1}


async def test_retry_loop_stops_as_soon_as_circuit_opens():
    f = Flaky(failures=99)
    r = Resilient("svc", Policy(retries=10, idempotent=True, circuit_breaker_threshold=3, **FAST))
    with pytest.raises(CircuitOpenError):
        await r.call(f)
    assert f.calls == 3  # attempt 4 was rejected, and was not retried


async def test_automatic_recovery(clock):
    f = Flaky(failures=2)
    r = Resilient("svc", Policy(circuit_breaker_threshold=2, recovery_timeout=5), clock=clock)
    for _ in range(2):
        with pytest.raises(ConnectionError):
            await r.call(f)
    assert r.breaker.state is State.OPEN
    clock.advance(5)
    assert await r.call(f) == "ok"  # the half-open probe succeeds
    assert r.breaker.state is State.CLOSED
    assert r.metrics.transitions == {"closed->open": 1, "open->half_open": 1, "half_open->closed": 1}


async def test_failed_probe_reopens_circuit(clock):
    f = Flaky(failures=99)
    r = Resilient("svc", Policy(circuit_breaker_threshold=1, recovery_timeout=5), clock=clock)
    with pytest.raises(ConnectionError):
        await r.call(f)
    clock.advance(5)
    with pytest.raises(ConnectionError):
        await r.call(f)  # probe fails
    assert r.breaker.state is State.OPEN
    with pytest.raises(CircuitOpenError):
        await r.call(f)


async def test_errors_outside_trip_on_do_not_open_the_circuit():
    f = Flaky(failures=99, exc=KeyError)
    r = Resilient("svc", Policy(circuit_breaker_threshold=2, trip_on=(ConnectionError,)))
    for _ in range(5):
        with pytest.raises(KeyError):
            await r.call(f)
    assert r.breaker.state is State.CLOSED


async def test_breaker_can_be_disabled():
    f = Flaky(failures=99)
    r = Resilient("svc", Policy(circuit_breaker_threshold=None))
    for _ in range(10):
        with pytest.raises(ConnectionError):
            await r.call(f)
    assert r.breaker is None and f.calls == 10


# ------------------------------------------------------------------ fallback
async def test_static_fallback_when_dependency_fails():
    r = Resilient("svc", Policy(), fallback=Fallback.static("cached"))
    assert await r.call(Flaky(failures=1)) == "cached"
    assert r.metrics.fallbacks == 1 and r.metrics.failures == 1


async def test_fallback_function_sees_error_and_arguments():
    r = Resilient("svc", fallback=Fallback(lambda exc, v: f"{type(exc).__name__}:{v}"))
    assert await r.call(Flaky(failures=1), "x") == "ConnectionError:x"


async def test_fallback_covers_open_circuit():
    r = Resilient("svc", Policy(circuit_breaker_threshold=1), fallback=Fallback.static("degraded"))
    f = Flaky(failures=99)
    assert await r.call(f) == "degraded"  # real failure opens the circuit
    assert await r.call(f) == "degraded"  # rejected call, served by fallback
    assert f.calls == 1 and r.metrics.rejections == 1


async def test_errors_the_fallback_does_not_handle_still_propagate():
    fb = Fallback.static("cached", handles=(ConnectionError,))
    r = Resilient("svc", fallback=fb)
    with pytest.raises(ValueError):
        await r.call(Flaky(failures=1, exc=ValueError))


async def test_fallback_is_not_used_on_success():
    r = Resilient("svc", fallback=Fallback.static("cached"))
    assert await r.call(Flaky()) == "ok" and r.metrics.fallbacks == 0


# ------------------------------------------------------------------ decorator
async def test_decorator_preserves_metadata_and_works():
    r = Resilient("svc")

    @r.protect
    async def add(a, b):
        """Adds."""
        return a + b

    assert await add(1, 2) == 3
    assert add.__name__ == "add" and add.__doc__ == "Adds." and add.resilient is r


async def test_decorator_with_fallback_override():
    r = Resilient("svc")

    @r.protect(fallback=Fallback.static(0))
    async def boom():
        raise ConnectionError

    assert await boom() == 0


# ------------------------------------------------------------------ concurrency / cancellation
async def test_many_concurrent_successful_calls():
    r = Resilient("svc", Policy(timeout=2))

    async def work(i):
        await asyncio.sleep(random.random() * 0.01)
        return i

    results = await asyncio.gather(*(r.call(work, i) for i in range(200)))
    assert results == list(range(200))
    assert r.metrics.requests == r.metrics.successes == 200
    assert r.breaker.state is State.CLOSED


async def test_calls_during_open_circuit_are_rejected_concurrently():
    f = Flaky(failures=99)
    r = Resilient("svc", Policy(circuit_breaker_threshold=3))
    for _ in range(3):
        with pytest.raises(ConnectionError):
            await r.call(f)
    results = await asyncio.gather(*(r.call(f) for _ in range(100)), return_exceptions=True)
    assert all(isinstance(x, CircuitOpenError) for x in results)
    assert f.calls == 3 and r.metrics.rejections == 100


async def test_cancelled_call_is_not_counted_as_a_failure():
    started = asyncio.Event()

    async def slow():
        started.set()
        await asyncio.sleep(10)

    r = Resilient("svc", Policy(timeout=None, circuit_breaker_threshold=1))
    task = asyncio.create_task(r.call(slow))
    await started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert r.metrics.failures == 0 and r.metrics.successes == 0
    assert r.breaker.state is State.CLOSED


async def test_cancelled_probe_releases_its_half_open_slot(clock):
    r = Resilient("svc", Policy(circuit_breaker_threshold=1, recovery_timeout=5, timeout=None), clock=clock)
    with pytest.raises(ConnectionError):
        await r.call(Flaky(failures=1))
    clock.advance(5)

    started = asyncio.Event()

    async def slow():
        started.set()
        await asyncio.sleep(10)

    probe = asyncio.create_task(r.call(slow))
    await started.wait()
    with pytest.raises(CircuitOpenError):  # slot is taken while the probe is running
        await r.call(Flaky())
    probe.cancel()
    with pytest.raises(asyncio.CancelledError):
        await probe
    assert await r.call(Flaky()) == "ok"  # slot is free again, probe succeeds
    assert r.breaker.state is State.CLOSED


def test_status_is_a_plain_debuggable_dict():
    status = Resilient("svc").status()
    assert status["name"] == "svc"
    assert status["circuit"]["state"] == "closed"
    assert status["metrics"]["requests"] == 0
