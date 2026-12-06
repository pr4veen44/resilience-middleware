"""Retry with exponential backoff and jitter."""

from __future__ import annotations

import asyncio
import random
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import TypeVar

T = TypeVar("T")


@dataclass(frozen=True)
class Backoff:
    """delay(n) = min(max_delay, base * factor**(n-1)), optionally "full jitter"ed.

    Full jitter draws uniformly from [0, delay], which spreads out clients that
    failed at the same moment so they do not all retry in lockstep.
    """

    base: float = 0.1
    factor: float = 2.0
    max_delay: float = 30.0
    jitter: bool = True

    def delay(self, retry_number: int, rng: random.Random | None = None) -> float:
        """Delay before retry number ``retry_number`` (1 = first retry)."""
        try:
            ceiling = min(self.max_delay, self.base * self.factor ** (retry_number - 1))
        except OverflowError:
            ceiling = self.max_delay
        if not self.jitter:
            return ceiling
        return (rng or random).uniform(0.0, ceiling)


async def retry_async(
    attempt: Callable[[], Awaitable[T]],
    *,
    retries: int,
    should_retry: Callable[[Exception], bool],
    backoff: Backoff,
    on_retry: Callable[[int, Exception, float], None] | None = None,
    time_left: Callable[[], float | None] | None = None,
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    rng: random.Random | None = None,
) -> T:
    """Run ``attempt`` up to ``retries + 1`` times.

    Only ``Exception`` is caught, so ``asyncio.CancelledError`` always propagates
    immediately (including while sleeping between attempts). If ``time_left`` says
    the next backoff would outlast the remaining budget, the last error is raised
    instead of starting a retry that cannot finish.
    """
    retry_number = 0
    while True:
        try:
            return await attempt()
        except Exception as exc:
            if retry_number >= retries or not should_retry(exc):
                raise
            retry_number += 1
            delay = backoff.delay(retry_number, rng)
            if time_left is not None:
                left = time_left()
                if left is not None and left <= delay:
                    raise
            if on_retry:
                on_retry(retry_number, exc, delay)
            await sleep(delay)
