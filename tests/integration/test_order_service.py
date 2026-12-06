import asyncio

from conftest import place_order
from payment_service import ScenarioRequest


async def test_normal_operation(stack):
    resp = await place_order(stack)
    assert resp.status_code == 201
    assert resp.json()["status"] == "confirmed"
    assert stack.payment_scenario.requests_seen == 1


async def test_retry_rides_out_a_temporary_failure(stack):
    stack.payment_scenario.configure(ScenarioRequest(mode="outage"))
    task = asyncio.create_task(place_order(stack))
    while stack.payment_scenario.requests_seen < 2:  # let two attempts fail...
        await asyncio.sleep(0.005)
    stack.payment_scenario.reset()  # ...then payment comes back before attempt 3
    resp = await task
    assert resp.status_code == 201 and resp.json()["status"] == "confirmed"
    assert stack.payment_scenario.requests_seen == 3
    assert stack.resilient.metrics.retries == 2


async def test_circuit_opens_then_rejects_without_touching_payment(stack):
    await stack.payment.put("/admin/scenario", json={"mode": "outage"})
    # threshold 4: order 1 uses 3 attempts, order 2 trips the breaker on its first attempt
    for _ in range(2):
        resp = await place_order(stack)
        assert resp.status_code == 202 and resp.json()["status"] == "payment_pending"
    assert stack.resilient.breaker.state.value == "open"

    seen = stack.payment_scenario.requests_seen
    resp = await place_order(stack)
    assert resp.status_code == 202
    assert resp.json()["reason"] == "CircuitOpenError"
    assert stack.payment_scenario.requests_seen == seen  # rejected locally, payment never called
    assert stack.resilient.metrics.rejections >= 1

    status = (await stack.orders.get("/resilience")).json()
    assert status["circuit"]["state"] == "open"


async def test_pending_orders_are_never_reported_as_paid(stack):
    await stack.payment.put("/admin/scenario", json={"mode": "outage"})
    body = (await place_order(stack)).json()
    assert body["status"] == "payment_pending" and "charge_id" not in body
    assert (await stack.payment.get("/admin/charges")).json()["count"] == 0


async def test_automatic_recovery(stack):
    await stack.payment.put("/admin/scenario", json={"mode": "outage"})
    for _ in range(3):
        await place_order(stack)
    assert stack.resilient.breaker.state.value == "open"

    await stack.payment.put("/admin/scenario", json={"mode": "normal"})
    await asyncio.sleep(0.35)  # recovery_timeout is 0.3s
    resp = await place_order(stack)
    assert resp.status_code == 201 and resp.json()["status"] == "confirmed"
    assert stack.resilient.breaker.state.value == "closed"
    assert stack.resilient.metrics.transitions["half_open->closed"] == 1


async def test_slow_payment_times_out_and_falls_back(stack):
    await stack.payment.put("/admin/scenario", json={"mode": "slow", "delay": 5})
    resp = await place_order(stack)
    assert resp.status_code == 202
    assert resp.json()["status"] == "payment_pending"
    assert stack.resilient.metrics.timeouts >= 1


async def test_business_errors_do_not_retry_or_trip_the_breaker(stack):
    for _ in range(6):  # more than the breaker threshold
        resp = await place_order(stack, amount=50_000)
        assert resp.status_code == 402 and resp.json()["status"] == "payment_declined"
    assert stack.payment_scenario.requests_seen == 6  # no retries
    assert stack.resilient.breaker.state.value == "closed"


async def test_concurrent_orders(stack):
    responses = await asyncio.gather(*(place_order(stack) for _ in range(30)))
    assert all(r.status_code == 201 for r in responses)
    assert (await stack.payment.get("/admin/charges")).json()["count"] == 30


async def test_prometheus_endpoint_exposes_resilience_metrics(stack):
    await place_order(stack)
    text = (await stack.orders.get("/metrics")).text
    assert 'resilience_requests_total{service="payment-service"} 1.0' in text
    assert 'resilience_circuit_state{service="payment-service"} 0.0' in text
