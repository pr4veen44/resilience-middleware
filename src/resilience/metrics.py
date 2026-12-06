"""Plain in-process counters. No dependencies; export them however you like."""

from __future__ import annotations

import threading
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .breaker import State


@dataclass
class Metrics:
    """Counters for one :class:`~resilience.Resilient` instance.

    ``requests`` counts calls to the protected function (one per ``call``, however
    many retries it took). ``failures`` counts calls that ended in an exception
    *before* any fallback ran, so rejected and timed-out calls are included.
    """

    requests: int = 0
    successes: int = 0
    failures: int = 0
    retries: int = 0
    timeouts: int = 0
    rejections: int = 0  # calls rejected by an open circuit
    fallbacks: int = 0
    transitions: dict[str, int] = field(default_factory=dict)  # e.g. {"closed->open": 1}
    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False, compare=False)

    def incr(self, name: str, amount: int = 1) -> None:
        with self._lock:
            setattr(self, name, getattr(self, name) + amount)

    def record_transition(self, old: State, new: State) -> None:
        key = f"{old.value}->{new.value}"
        with self._lock:
            self.transitions[key] = self.transitions.get(key, 0) + 1

    def snapshot(self) -> dict[str, object]:
        with self._lock:
            return {
                "requests": self.requests,
                "successes": self.successes,
                "failures": self.failures,
                "retries": self.retries,
                "timeouts": self.timeouts,
                "rejections": self.rejections,
                "fallbacks": self.fallbacks,
                "transitions": dict(self.transitions),
            }
