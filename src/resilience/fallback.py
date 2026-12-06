"""Fallbacks: what to return when the protected call ultimately fails."""

from __future__ import annotations

import inspect
from collections.abc import Callable
from typing import Any


class Fallback:
    """Produce a substitute result when a call fails.

    ``handler(exc, *args, **kwargs)`` receives the exception and the original call
    arguments; it may be sync or async. ``handles`` limits which exceptions trigger
    it; anything else propagates.

    A fallback must never pretend a critical operation succeeded. For a payment,
    return an explicit "pending" result (and reconcile later), not "paid".
    """

    def __init__(
        self,
        handler: Callable[..., Any],
        *,
        handles: tuple[type[Exception], ...] = (Exception,),
    ) -> None:
        self._handler = handler
        self._handles = handles

    @classmethod
    def static(cls, value: Any, *, handles: tuple[type[Exception], ...] = (Exception,)) -> Fallback:
        """Always return ``value`` (the same object each time; don't hand out mutable state)."""
        return cls(lambda *_args, **_kwargs: value, handles=handles)

    def handles(self, exc: Exception) -> bool:
        return isinstance(exc, self._handles)

    async def resolve(self, exc: Exception, *args: Any, **kwargs: Any) -> Any:
        result = self._handler(exc, *args, **kwargs)
        if inspect.isawaitable(result):
            result = await result
        return result
