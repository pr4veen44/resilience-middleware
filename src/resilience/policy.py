"""Validated configuration for a :class:`~resilience.Resilient` instance."""

from __future__ import annotations

from pydantic import BaseModel, ConfigDict, Field

ExceptionTypes = tuple[type[Exception], ...]


class Policy(BaseModel):
    """All knobs in one immutable, validated object."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    # -- timeouts
    timeout: float | None = Field(
        10.0, gt=0, description="Overall budget in seconds for one call, retries included. None = no limit."
    )
    attempt_timeout: float | None = Field(
        None, gt=0, description="Limit for a single attempt. Needed for retries to help against hangs."
    )

    # -- retries
    retries: int = Field(0, ge=0, description="Extra attempts after the first one.")
    idempotent: bool = Field(
        False,
        description="Set True only if repeating the call is safe. Retries are skipped otherwise.",
    )
    backoff_base: float = Field(0.1, ge=0, description="Delay before the first retry, in seconds.")
    backoff_factor: float = Field(2.0, ge=1)
    backoff_max: float = Field(30.0, ge=0)
    jitter: bool = True
    retry_on: ExceptionTypes = Field((Exception,), description="Exceptions worth retrying.")

    # -- circuit breaker
    circuit_breaker_threshold: int | None = Field(
        5, ge=1, description="Consecutive failures that open the circuit. None disables the breaker."
    )
    recovery_timeout: float = Field(30.0, gt=0, description="Seconds OPEN before probing again.")
    half_open_max_calls: int = Field(1, ge=1, description="Probe calls allowed while HALF_OPEN.")
    trip_on: ExceptionTypes = Field(
        (Exception,),
        description="Exceptions that count as dependency failures. Others (e.g. a 404) count as healthy.",
    )
