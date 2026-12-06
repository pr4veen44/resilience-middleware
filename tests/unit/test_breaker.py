import asyncio
from concurrent.futures import ThreadPoolExecutor

import pytest

from resilience import CircuitBreaker, CircuitOpenError, State


def make(clock, transitions=None, **kw):
    kw.setdefault("failure_threshold", 3)
    kw.setdefault("recovery_timeout", 10.0)
    cb = (lambda old, new: transitions.append((old, new))) if transitions is not None else None
    return CircuitBreaker("t", clock=clock, on_transition=cb, **kw)


def fail(breaker, n=1):
    for _ in range(n):
        breaker.record_failure(breaker.acquire())


def test_starts_closed(clock):
    assert make(clock).state is State.CLOSED


def test_opens_after_consecutive_failures(clock):
    transitions = []
    b = make(clock, transitions)
    fail(b, 2)
    assert b.state is State.CLOSED
    fail(b)
    assert b.state is State.OPEN
    assert transitions == [(State.CLOSED, State.OPEN)]


def test_success_resets_consecutive_failure_count(clock):
    b = make(clock)
    fail(b, 2)
    b.record_success(b.acquire())
    fail(b, 2)
    assert b.state is State.CLOSED


def test_open_circuit_rejects_with_retry_after(clock):
    b = make(clock)
    fail(b, 3)
    clock.advance(4)
    with pytest.raises(CircuitOpenError) as info:
        b.acquire()
    assert info.value.retry_after == pytest.approx(6.0)
    assert info.value.name == "t"


def test_moves_to_half_open_after_recovery_timeout(clock):
    transitions = []
    b = make(clock, transitions)
    fail(b, 3)
    clock.advance(9.9)
    assert b.state is State.OPEN
    clock.advance(0.2)
    assert b.state is State.HALF_OPEN
    assert transitions[-1] == (State.OPEN, State.HALF_OPEN)


def test_half_open_limits_concurrent_probes(clock):
    b = make(clock, half_open_max_calls=2)
    fail(b, 3)
    clock.advance(10)
    b.acquire()
    b.acquire()
    with pytest.raises(CircuitOpenError):
        b.acquire()


def test_probe_success_closes_circuit(clock):
    b = make(clock)
    fail(b, 3)
    clock.advance(10)
    b.record_success(b.acquire())
    assert b.state is State.CLOSED
    assert b.snapshot()["consecutive_failures"] == 0


def test_all_probes_must_succeed_before_closing(clock):
    b = make(clock, half_open_max_calls=2)
    fail(b, 3)
    clock.advance(10)
    p1, p2 = b.acquire(), b.acquire()
    b.record_success(p1)
    assert b.state is State.HALF_OPEN
    b.record_success(p2)
    assert b.state is State.CLOSED


def test_probe_failure_reopens_and_restarts_timer(clock):
    b = make(clock)
    fail(b, 3)
    clock.advance(10)
    b.record_failure(b.acquire())
    assert b.state is State.OPEN
    clock.advance(5)
    assert b.state is State.OPEN  # timer restarted at the failed probe
    clock.advance(5)
    assert b.state is State.HALF_OPEN


def test_released_permit_frees_probe_slot(clock):
    b = make(clock)
    fail(b, 3)
    clock.advance(10)
    permit = b.acquire()
    b.release(permit)
    assert b.acquire() is not None  # a new probe is admitted


def test_stale_probe_result_is_ignored(clock):
    b = make(clock)
    fail(b, 3)
    clock.advance(10)
    stale = b.acquire()
    b.record_failure(stale)  # reopens
    clock.advance(10)
    fresh = b.acquire()  # new half-open window
    b.record_success(stale)  # must not count towards the new window
    assert b.state is State.HALF_OPEN
    b.record_success(fresh)
    assert b.state is State.CLOSED


def test_guard_records_outcomes(clock):
    b = make(clock, failure_threshold=2)
    for _ in range(2):
        with pytest.raises(ValueError), b.guard():
            raise ValueError
    assert b.state is State.OPEN


def test_guard_can_ignore_non_dependency_errors(clock):
    b = make(clock, failure_threshold=1)
    with pytest.raises(KeyError), b.guard(lambda e: not isinstance(e, KeyError)):
        raise KeyError
    assert b.state is State.CLOSED


def test_guard_does_not_count_cancellation(clock):
    b = make(clock, failure_threshold=1)
    with pytest.raises(asyncio.CancelledError), b.guard():
        raise asyncio.CancelledError
    assert b.state is State.CLOSED


def test_reset_forces_closed(clock):
    b = make(clock)
    fail(b, 3)
    b.reset()
    assert b.state is State.CLOSED


def test_invalid_configuration():
    with pytest.raises(ValueError):
        CircuitBreaker(failure_threshold=0)


def test_thread_safety(clock):
    transitions = []
    b = make(clock, transitions, failure_threshold=500)

    def hammer():
        for _ in range(100):
            try:
                b.record_failure(b.acquire())
            except CircuitOpenError:
                pass

    with ThreadPoolExecutor(8) as pool:
        list(pool.map(lambda _: hammer(), range(8)))
    assert b.state is State.OPEN
    assert transitions == [(State.CLOSED, State.OPEN)]  # opened exactly once


async def test_asyncio_half_open_admits_only_limited_probes(clock):
    b = make(clock, half_open_max_calls=3)
    fail(b, 3)
    clock.advance(10)
    in_dependency = 0
    max_seen = 0

    async def probe():
        nonlocal in_dependency, max_seen
        with b.guard():
            in_dependency += 1
            max_seen = max(max_seen, in_dependency)
            await asyncio.sleep(0.01)
            in_dependency -= 1

    results = await asyncio.gather(*(probe() for _ in range(20)), return_exceptions=True)
    assert sum(isinstance(r, CircuitOpenError) for r in results) == 17
    assert max_seen == 3
    assert b.state is State.CLOSED
