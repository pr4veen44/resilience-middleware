"""Order Service: calls the Payment Service through the resilience library."""

from __future__ import annotations

import os
import uuid
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI, Response
from fastapi.responses import JSONResponse
from prometheus_client import CollectorRegistry, generate_latest
from prometheus_client.core import CounterMetricFamily, GaugeMetricFamily
from prometheus_client.registry import Collector
from pydantic import BaseModel, Field

from resilience import Fallback, Policy, Resilient, ResilienceError, State

PAYMENT_URL = os.getenv("PAYMENT_URL", "http://localhost:8001")


class OrderRequest(BaseModel):
    item: str
    amount: float = Field(gt=0)


class PaymentUnavailable(Exception):
    """Payment answered 5xx: the *service* is unhealthy."""


class PaymentDeclined(Exception):
    """Payment answered 4xx: the service is healthy, it just said no. Never retry, never trip."""


async def charge_payment(client: httpx.AsyncClient, order_id: str, amount: float) -> dict:
    # The order id doubles as the idempotency key, so a retried charge cannot double-bill.
    resp = await client.post(
        "/charge", json={"order_id": order_id, "amount": amount}, headers={"Idempotency-Key": order_id}
    )
    if resp.status_code >= 500:
        raise PaymentUnavailable(f"payment returned {resp.status_code}")
    if resp.status_code >= 400:
        raise PaymentDeclined(resp.json().get("detail", "declined"))
    return resp.json()


def payment_pending(exc: Exception, client: httpx.AsyncClient, order_id: str, amount: float) -> dict:
    """Fallback. Deliberately NOT {"status": "paid"}: the money has not moved.

    The order is kept as ``payment_pending`` so it can be retried or reconciled later.
    """
    return {"status": "pending", "reason": type(exc).__name__}


DEFAULT_POLICY = Policy(
    timeout=3.0,  # whole call, retries included
    attempt_timeout=1.0,  # one attempt
    retries=2,
    idempotent=True,  # safe only because we send an Idempotency-Key
    backoff_base=0.1,
    circuit_breaker_threshold=5,
    recovery_timeout=5.0,
    retry_on=(httpx.TransportError, PaymentUnavailable),
    trip_on=(httpx.TransportError, PaymentUnavailable),
)


class ResilienceCollector(Collector):
    """Exposes a Resilient instance's counters to Prometheus (kept out of the core library)."""

    STATE_VALUE = {State.CLOSED: 0, State.HALF_OPEN: 1, State.OPEN: 2}

    def __init__(self, resilient: Resilient) -> None:
        self._r = resilient

    def collect(self):
        snap, name = self._r.metrics.snapshot(), self._r.name
        for key, doc in [
            ("requests", "Calls through the resilience layer"),
            ("successes", "Calls that succeeded"),
            ("failures", "Calls that failed before any fallback"),
            ("retries", "Retry attempts"),
            ("timeouts", "Timeouts (attempt or overall)"),
            ("rejections", "Calls rejected by an open circuit"),
            ("fallbacks", "Calls answered by the fallback"),
        ]:
            family = CounterMetricFamily(f"resilience_{key}", doc, labels=["service"])
            family.add_metric([name], snap[key])
            yield family
        transitions = CounterMetricFamily(
            "resilience_circuit_transitions", "Circuit state transitions", labels=["service", "from", "to"]
        )
        for key, count in snap["transitions"].items():
            old, new = key.split("->")
            transitions.add_metric([name, old, new], count)
        yield transitions
        if self._r.breaker:
            gauge = GaugeMetricFamily("resilience_circuit_state", "0=closed 1=half_open 2=open", labels=["service"])
            gauge.add_metric([name], self.STATE_VALUE[self._r.breaker.state])
            yield gauge


def create_order_app(
    payment_client: httpx.AsyncClient | None = None, policy: Policy = DEFAULT_POLICY
) -> FastAPI:
    """``payment_client`` can be injected (tests wire it straight to the Payment ASGI app)."""

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        if payment_client is None:
            app.state.http = httpx.AsyncClient(base_url=PAYMENT_URL, timeout=10.0)
        yield
        if payment_client is None:
            await app.state.http.aclose()

    app = FastAPI(title="Order Service (demo)", lifespan=lifespan)
    app.state.http = payment_client
    app.state.orders = orders = {}
    app.state.payment = payment = Resilient(
        "payment-service",
        policy,
        fallback=Fallback(
            payment_pending, handles=(ResilienceError, httpx.TransportError, PaymentUnavailable)
        ),
    )
    registry = CollectorRegistry()
    registry.register(ResilienceCollector(payment))

    @app.post("/orders")
    async def create_order(req: OrderRequest):
        order_id = uuid.uuid4().hex[:8]
        order = {"order_id": order_id, "item": req.item, "amount": req.amount}
        try:
            result = await payment.call(charge_payment, app.state.http, order_id, req.amount)
        except PaymentDeclined as exc:
            order |= {"status": "payment_declined", "detail": str(exc)}
            orders[order_id] = order
            return JSONResponse(order, status_code=402)

        if result["status"] == "paid":
            order |= {"status": "confirmed", "charge_id": result["charge_id"]}
            code = 201
        else:  # fallback answered: accept the order, but say clearly that it is not paid
            order |= {"status": "payment_pending", "reason": result["reason"]}
            code = 202
        order["circuit"] = payment.breaker.state.value
        orders[order_id] = order
        return JSONResponse(order, status_code=code)

    @app.get("/orders/{order_id}")
    async def get_order(order_id: str):
        return orders.get(order_id) or JSONResponse({"detail": "not found"}, status_code=404)

    @app.get("/resilience")
    async def resilience_status():
        """Circuit state and counters: handy while watching the demo."""
        return payment.status()

    @app.get("/metrics")
    async def metrics():
        return Response(generate_latest(registry), media_type="text/plain; version=0.0.4")

    return app


app = create_order_app()
