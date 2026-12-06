"""Timeouts for async calls."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from typing import Literal, TypeVar

from .exceptions import ResilienceTimeoutError

T = TypeVar("T")


async def with_timeout(
    call: Callable[[], Awaitable[T]],
    timeout: float | None,
    *,
    name: str = "call",
    scope: Literal["attempt", "overall"] = "attempt",
    on_timeout: Callable[[], None] | None = None,
) -> T:
    """Await ``call()``, cancelling it if it takes longer than ``timeout`` seconds.

    ``asyncio.timeout`` cancels the awaited work *inside the current task*, so
    ``finally`` blocks and ``async with`` cleanup in the callee run before this
    function raises :class:`ResilienceTimeoutError`. A ``TimeoutError`` raised by
    the callee itself (e.g. an HTTP client's own timeout) is passed through
    unchanged rather than being mistaken for ours.
    """
    if timeout is None:
        return await call()
    try:
        async with asyncio.timeout(timeout) as scope_cm:
            return await call()
    except TimeoutError:
        if not scope_cm.expired():
            raise
        if on_timeout:
            on_timeout()
        raise ResilienceTimeoutError(name, timeout, scope) from None
