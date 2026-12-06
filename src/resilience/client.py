"""The public entry point: :class:`Resilient`.

Execution order for one ``call``::

    Fallback                       (outermost: only sees the final outcome)
      -> overall deadline          (policy.timeout, shared by every attempt)
        -> retry loop              (policy.retries, backoff + jitter)
          -> circuit breaker       (checked on *every* attempt)
            -> attempt timeout     (policy.attempt_timeout, capped by the deadline)
              -> your async function

Because the breaker sits inside the retry loop, a retry storm stops the moment
the circuit opens: the next attempt is rejected and, being a CircuitOpenError,
is never retried.
"""

from __future__ import annotations

import asyncio
import functools
import inspect
import logging
import random
import time
from collections.abc import Awaitable, Callable
from contextlib import AbstractContextManager, nullcontext
from typing import Any, Literal, TypeVar

from .breaker import CircuitBreaker, State
from .exceptions import CircuitOpenError, ResilienceTimeoutError
from .fallback import Fallback
from .metrics import Metrics
from .policy import Policy
from .retry import Backoff, retry_async
from .timeout import with_timeout

T = TypeVar("T")
logger = logging.getLogger("resilience")


class Resilient:
    """Protects calls to one downstream dependency.

    Create one instance per dependency and share it: the circuit breaker's state
    is per instance, so every caller of that dependency should go through the same one.

    ``clock``, ``sleep`` and ``rng`` exist so tests can control time and randomness.
    """

    def __init__(
        self,
        name: str,
        policy: Policy | None = None,
        *,
        fallback: Fallback | None = None,
        metrics: Metrics | None = None,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
        rng: random.Random | None = None,
    ) -> None:
        self.name = name
        self.policy = policy or Policy()
        self.fallback = fallback
        self.metrics = metrics or Metrics()
        self._sleep = sleep
        self._rng = rng
        self._backoff = Backoff(
            self.policy.backoff_base,
            self.policy.backoff_factor,
            self.policy.backoff_max,
            self.policy.jitter,
        )
        self.breaker: CircuitBreaker | None = None
        if self.policy.circuit_breaker_threshold is not None:
            self.breaker = CircuitBreaker(
                name,
                failure_threshold=self.policy.circuit_breaker_threshold,
                recovery_timeout=self.policy.recovery_timeout,
                half_open_max_calls=self.policy.half_open_max_calls,
                clock=clock,
                on_transition=self._on_transition,
                on_reject=lambda: self.metrics.incr("rejections"),
            )

    # ------------------------------------------------------------------ public API
    async def call(self, func: Callable[..., Awaitable[T]], /, *args: Any, **kwargs: Any) -> T:
        """Call ``func(*args, **kwargs)`` under this instance's policy."""
        return await self._execute(
            func, args, kwargs, idempotent=self.policy.idempotent, fallback=self.fallback
        )

    def protect(
        self,
        func: Callable[..., Awaitable[T]] | None = None,
        *,
        idempotent: bool | None = None,
        fallback: Fallback | None = None,
    ) -> Any:
        """Decorator form. ``idempotent`` / ``fallback`` override the instance defaults.

            @payment.protect
            async def charge(...): ...

            @payment.protect(idempotent=True, fallback=Fallback.static(None))
            async def get_balance(...): ...
        """

        def decorate(f: Callable[..., Awaitable[T]]) -> Callable[..., Awaitable[T]]:
            @functools.wraps(f)
            async def wrapper(*args: Any, **kwargs: Any) -> T:
                return await self._execute(
                    f,
                    args,
                    kwargs,
                    idempotent=self.policy.idempotent if idempotent is None else idempotent,
                    fallback=fallback if fallback is not None else self.fallback,
                )

            wrapper.resilient = self  # type: ignore[attr-defined]
            return wrapper

        return decorate(func) if func is not None else decorate

    def status(self) -> dict[str, object]:
        """Breaker state plus counters, for debugging endpoints."""
        return {
            "name": self.name,
            "circuit": self.breaker.snapshot() if self.breaker else None,
            "metrics": self.metrics.snapshot(),
        }

    # ------------------------------------------------------------------ internals
    async def _execute(
        self,
        func: Callable[..., Awaitable[T]],
        args: tuple[Any, ...],
        kwargs: dict[str, Any],
        *,
        idempotent: bool,
        fallback: Fallback | None,
    ) -> Any:
        self.metrics.incr("requests")
        try:
            result = await self._run(func, args, kwargs, idempotent)
        except Exception as exc:  # CancelledError is not an Exception: it passes straight through
            self.metrics.incr("failures")
            if fallback is not None and fallback.handles(exc):
                logger.warning("%s: %s; using fallback", self.name, exc)
                self.metrics.incr("fallbacks")
                return await fallback.resolve(exc, *args, **kwargs)
            raise
        self.metrics.incr("successes")
        return result

    async def _run(
        self,
        func: Callable[..., Awaitable[T]],
        args: tuple[Any, ...],
        kwargs: dict[str, Any],
        idempotent: bool,
    ) -> T:
        policy = self.policy
        loop = asyncio.get_running_loop()
        deadline = loop.time() + policy.timeout if policy.timeout is not None else None

        def time_left() -> float | None:
            return None if deadline is None else deadline - loop.time()

        async def invoke() -> T:
            result = func(*args, **kwargs)
            if not inspect.isawaitable(result):
                raise TypeError(f"{func!r} must be an async function (it did not return an awaitable)")
            return await result

        async def attempt() -> T:
            left = time_left()
            if left is not None and left <= 0:
                self.metrics.incr("timeouts")
                raise ResilienceTimeoutError(self.name, policy.timeout, "overall")
            limit, scope = self._attempt_limit(left)
            guard: AbstractContextManager[None] = (
                self.breaker.guard(self._is_dependency_failure) if self.breaker else nullcontext()
            )
            with guard:
                return await with_timeout(
                    invoke,
                    limit,
                    name=self.name,
                    scope=scope,
                    on_timeout=lambda: self.metrics.incr("timeouts"),
                )

        return await retry_async(
            attempt,
            retries=policy.retries if idempotent else 0,
            should_retry=self._should_retry,
            backoff=self._backoff,
            on_retry=self._on_retry,
            time_left=time_left,
            sleep=self._sleep,
            rng=self._rng,
        )

    def _attempt_limit(self, left: float | None) -> tuple[float | None, Literal["attempt", "overall"]]:
        per_attempt = self.policy.attempt_timeout
        if left is None:
            return per_attempt, "attempt"
        if per_attempt is None or left <= per_attempt:
            return left, "overall"
        return per_attempt, "attempt"

    def _should_retry(self, exc: Exception) -> bool:
        if isinstance(exc, CircuitOpenError):
            return False  # retrying into an open circuit is pointless
        if isinstance(exc, ResilienceTimeoutError):
            return exc.scope == "attempt"  # an exhausted overall budget cannot be retried
        return isinstance(exc, self.policy.retry_on)

    def _is_dependency_failure(self, exc: Exception) -> bool:
        return isinstance(exc, (ResilienceTimeoutError, *self.policy.trip_on))

    def _on_retry(self, retry_number: int, exc: Exception, delay: float) -> None:
        self.metrics.incr("retries")
        logger.debug("%s: retry %d in %.3fs after %r", self.name, retry_number, delay, exc)

    def _on_transition(self, old: State, new: State) -> None:
        self.metrics.record_transition(old, new)
        logger.info("%s: circuit %s -> %s", self.name, old.value, new.value)
