"""Circuit breaker.

CLOSED --(N consecutive failures)--> OPEN --(recovery_timeout elapsed)--> HALF_OPEN
HALF_OPEN --(all probes succeed)--> CLOSED
HALF_OPEN --(any probe fails)-----> OPEN

State is guarded by a ``threading.RLock``. Critical sections are short and never
``await``, so the breaker is safe to share between threads *and* asyncio tasks.
Callbacks run while the lock is held: keep them fast and non-blocking.
"""

from __future__ import annotations

import threading
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from enum import Enum

from .exceptions import CircuitOpenError


class State(str, Enum):
    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"


# ``None`` for an ordinary call; the half-open generation (an int) for a probe call.
Permit = int | None


class CircuitBreaker:
    def __init__(
        self,
        name: str = "default",
        *,
        failure_threshold: int = 5,
        recovery_timeout: float = 30.0,
        half_open_max_calls: int = 1,
        clock: Callable[[], float] = time.monotonic,
        on_transition: Callable[[State, State], None] | None = None,
        on_reject: Callable[[], None] | None = None,
    ) -> None:
        if failure_threshold < 1 or half_open_max_calls < 1 or recovery_timeout <= 0:
            raise ValueError("thresholds and recovery_timeout must be positive")
        self.name = name
        self._threshold = failure_threshold
        self._recovery = recovery_timeout
        self._max_probes = half_open_max_calls
        self._clock = clock
        self._on_transition = on_transition
        self._on_reject = on_reject

        self._lock = threading.RLock()
        self._state = State.CLOSED
        self._failures = 0  # consecutive failures while CLOSED
        self._opened_at: float | None = None
        self._generation = 0  # bumped on every entry to HALF_OPEN
        self._probes_in_flight = 0
        self._probe_successes = 0

    # ------------------------------------------------------------------ inspection
    @property
    def state(self) -> State:
        """Current state. An expired OPEN circuit is reported (and recorded) as HALF_OPEN."""
        with self._lock:
            self._refresh()
            return self._state

    def snapshot(self) -> dict[str, object]:
        """Everything you need to debug the breaker, as a plain dict."""
        with self._lock:
            self._refresh()
            return {
                "name": self.name,
                "state": self._state.value,
                "consecutive_failures": self._failures,
                "failure_threshold": self._threshold,
                "recovery_timeout": self._recovery,
                "retry_after": self._retry_after(),
                "half_open_probes_in_flight": self._probes_in_flight,
            }

    # ------------------------------------------------------------------ core protocol
    def acquire(self) -> Permit:
        """Ask permission to call the dependency.

        Returns a permit to pass back to :meth:`record_success`, :meth:`record_failure`
        or :meth:`release`. Raises :class:`CircuitOpenError` if the call is rejected.
        """
        with self._lock:
            self._refresh()
            if self._state is State.OPEN:
                self._reject()
            if self._state is State.HALF_OPEN:
                if self._probes_in_flight + self._probe_successes >= self._max_probes:
                    self._reject()
                self._probes_in_flight += 1
                return self._generation
            return None

    def record_success(self, permit: Permit = None) -> None:
        with self._lock:
            if permit is not None:
                if not self._is_current_probe(permit):
                    return  # stale probe from an earlier half-open window
                self._probes_in_flight -= 1
                self._probe_successes += 1
                if self._probe_successes >= self._max_probes:
                    self._transition(State.CLOSED)
            elif self._state is State.CLOSED:
                self._failures = 0

    def record_failure(self, permit: Permit = None) -> None:
        with self._lock:
            if permit is not None:
                if self._is_current_probe(permit):
                    self._transition(State.OPEN)
            elif self._state is State.CLOSED:
                self._failures += 1
                if self._failures >= self._threshold:
                    self._transition(State.OPEN)

    def release(self, permit: Permit = None) -> None:
        """Give back a permit without recording an outcome (e.g. the call was cancelled)."""
        with self._lock:
            if permit is not None and self._is_current_probe(permit):
                self._probes_in_flight -= 1

    @contextmanager
    def guard(self, is_failure: Callable[[Exception], bool] | None = None) -> Iterator[None]:
        """Wrap one call: ``with breaker.guard(): await dependency()``.

        Exceptions for which ``is_failure`` returns False (default: all count) are
        treated as a healthy response. Cancellation is never counted either way.
        """
        permit = self.acquire()
        try:
            yield
        except Exception as exc:
            if is_failure is None or is_failure(exc):
                self.record_failure(permit)
            else:
                self.record_success(permit)
            raise
        except BaseException:  # CancelledError, KeyboardInterrupt, ...
            self.release(permit)
            raise
        else:
            self.record_success(permit)

    def reset(self) -> None:
        """Force the breaker back to CLOSED."""
        with self._lock:
            self._transition(State.CLOSED)

    # ------------------------------------------------------------------ internals
    def _is_current_probe(self, permit: int) -> bool:
        return self._state is State.HALF_OPEN and permit == self._generation

    def _refresh(self) -> None:
        if self._state is State.OPEN and self._retry_after() <= 0:
            self._transition(State.HALF_OPEN)

    def _retry_after(self) -> float:
        if self._state is not State.OPEN or self._opened_at is None:
            return 0.0
        return max(0.0, self._recovery - (self._clock() - self._opened_at))

    def _reject(self) -> None:
        if self._on_reject:
            self._on_reject()
        retry_after = self._retry_after() if self._state is State.OPEN else None
        raise CircuitOpenError(self.name, retry_after)

    def _transition(self, new: State) -> None:
        old = self._state
        if old is new:
            return
        self._state = new
        self._probes_in_flight = 0
        self._probe_successes = 0
        if new is State.OPEN:
            self._opened_at = self._clock()
        elif new is State.HALF_OPEN:
            self._generation += 1
        else:  # CLOSED
            self._failures = 0
            self._opened_at = None
        if self._on_transition:
            self._on_transition(old, new)
