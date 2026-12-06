"""Exceptions raised by the library itself (as opposed to the protected function)."""

from __future__ import annotations

from typing import Literal


class ResilienceError(Exception):
    """Base class for every error raised by this library."""


class CircuitOpenError(ResilienceError):
    """The circuit breaker rejected the call without invoking the dependency."""

    def __init__(self, name: str, retry_after: float | None = None) -> None:
        self.name = name
        self.retry_after = retry_after
        hint = f"; probing again in about {retry_after:.1f}s" if retry_after else ""
        super().__init__(f"circuit '{name}' is open{hint}")


class ResilienceTimeoutError(ResilienceError, TimeoutError):
    """A protected call exceeded its time limit.

    ``scope`` is ``"attempt"`` when a single attempt hit ``attempt_timeout`` and
    ``"overall"`` when the total ``timeout`` budget (all retries included) ran out.
    """

    def __init__(
        self, name: str, timeout: float | None, scope: Literal["attempt", "overall"] = "attempt"
    ) -> None:
        self.name = name
        self.timeout = timeout
        self.scope = scope
        limit = f"{timeout:.2f}s" if timeout is not None else "its limit"
        super().__init__(f"call to '{name}' timed out after {limit} ({scope} timeout)")
