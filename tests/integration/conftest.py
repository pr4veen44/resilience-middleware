from types import SimpleNamespace

import httpx
import pytest_asyncio
from order_service import PaymentDeclined, PaymentUnavailable, create_order_app
from payment_service import create_payment_app

from resilience import Policy

TEST_POLICY = Policy(
    timeout=2.0,
    attempt_timeout=0.3,
    retries=2,
    idempotent=True,
    backoff_base=0.05,
    jitter=False,
    circuit_breaker_threshold=4,
    recovery_timeout=0.3,
    retry_on=(httpx.TransportError, PaymentUnavailable),
    trip_on=(httpx.TransportError, PaymentUnavailable),
)


@pytest_asyncio.fixture
async def stack():
    """Order app -> (in-process ASGI) -> Payment app. No sockets, no real services."""
    payment_app = create_payment_app()
    payment_http = httpx.AsyncClient(
        transport=httpx.ASGITransport(app=payment_app), base_url="http://payment"
    )
    order_app = create_order_app(payment_http, policy=TEST_POLICY)
    order_http = httpx.AsyncClient(transport=httpx.ASGITransport(app=order_app), base_url="http://order")
    yield SimpleNamespace(
        orders=order_http,
        payment=payment_http,  # also used to drive the payment admin API
        payment_scenario=payment_app.state.scenario,
        resilient=order_app.state.payment,
    )
    await order_http.aclose()
    await payment_http.aclose()


async def place_order(stack, amount=25.0):
    return await stack.orders.post("/orders", json={"item": "book", "amount": amount})
