"""Resilience middleware: timeout, retry, circuit breaker and fallback for async Python."""

from .breaker import CircuitBreaker, State
from .client import Resilient
from .exceptions import CircuitOpenError, ResilienceError, ResilienceTimeoutError
from .fallback import Fallback
from .metrics import Metrics
from .policy import Policy
from .retry import Backoff, retry_async
from .timeout import with_timeout

__version__ = "0.1.0"

__all__ = [
    "Backoff",
    "CircuitBreaker",
    "CircuitOpenError",
    "Fallback",
    "Metrics",
    "Policy",
    "Resilient",
    "ResilienceError",
    "ResilienceTimeoutError",
    "State",
    "retry_async",
    "with_timeout",
]
