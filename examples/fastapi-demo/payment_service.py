"""Payment Service: a deliberately unreliable downstream dependency.

Switch its behaviour at runtime with ``PUT /admin/scenario``:

    {"mode": "normal"}
    {"mode": "random_failures", "failure_rate": 0.5}
    {"mode": "slow", "delay": 3.0}
    {"mode": "outage", "recover_after": 10}     # back to normal after 10 seconds
"""

from __future__ import annotations

import asyncio
import random
import time
from typing import Literal

from fastapi import FastAPI, Header, HTTPException
from pydantic import BaseModel, Field

Mode = Literal["normal", "random_failures", "slow", "outage"]
DECLINE_ABOVE = 10_000  # amounts above this are declined with a 402: a *business* error, not an outage


class ChargeRequest(BaseModel):
    order_id: str
    amount: float = Field(gt=0)


class ScenarioRequest(BaseModel):
    mode: Mode = "normal"
    failure_rate: float = Field(0.5, ge=0, le=1, description="Used by random_failures.")
    delay: float = Field(3.0, ge=0, description="Seconds of latency, used by slow.")
    recover_after: float | None = Field(None, gt=0, description="Revert to normal after this many seconds.")


class Scenario:
    def __init__(self) -> None:
        self.requests_seen = 0
        self.reset()

    def reset(self) -> None:
        self.configure(ScenarioRequest())

    def configure(self, req: ScenarioRequest) -> None:
        self.mode, self.failure_rate, self.delay = req.mode, req.failure_rate, req.delay
        self.recover_at = time.monotonic() + req.recover_after if req.recover_after else None

    def describe(self) -> dict:
        remaining = None if self.recover_at is None else max(0.0, self.recover_at - time.monotonic())
        return {
            "mode": self.mode,
            "failure_rate": self.failure_rate,
            "delay": self.delay,
            "recovers_in": remaining,
            "requests_seen": self.requests_seen,
        }

    async def apply(self) -> None:
        """Misbehave according to the current scenario."""
        self.requests_seen += 1
        if self.recover_at is not None and time.monotonic() >= self.recover_at:
            self.reset()
        if self.mode == "outage":
            raise HTTPException(503, "payment service unavailable")
        if self.mode == "random_failures" and random.random() < self.failure_rate:
            raise HTTPException(500, "random failure")
        if self.mode == "slow":
            await asyncio.sleep(self.delay)


def create_payment_app() -> FastAPI:
    app = FastAPI(title="Payment Service (demo)")
    app.state.scenario = scenario = Scenario()
    app.state.charges = charges = {}  # idempotency key -> charge

    @app.get("/health")
    async def health():
        return {"status": "ok"}

    @app.post("/charge")
    async def charge(req: ChargeRequest, idempotency_key: str | None = Header(default=None)):
        await scenario.apply()
        # A repeated Idempotency-Key returns the original charge instead of charging twice.
        # This is what makes retrying a payment safe.
        if idempotency_key and idempotency_key in charges:
            return {**charges[idempotency_key], "replayed": True}
        if req.amount > DECLINE_ABOVE:
            raise HTTPException(402, "card declined")
        result = {
            "status": "paid",
            "charge_id": f"ch_{len(charges) + 1:04d}",
            "order_id": req.order_id,
            "amount": req.amount,
        }
        charges[idempotency_key or result["charge_id"]] = result
        return result

    @app.get("/admin/scenario")
    async def get_scenario():
        return scenario.describe()

    @app.put("/admin/scenario")
    async def set_scenario(req: ScenarioRequest):
        scenario.configure(req)
        return scenario.describe()

    @app.get("/admin/charges")
    async def list_charges():
        return {"count": len(charges), "charges": list(charges.values())}

    return app


app = create_payment_app()
