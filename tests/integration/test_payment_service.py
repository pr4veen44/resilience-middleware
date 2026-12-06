import asyncio

import httpx
from payment_service import create_payment_app


async def make_client():
    app = create_payment_app()
    return app, httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://p")


async def test_idempotency_key_prevents_double_charge():
    _, c = await make_client()
    body = {"order_id": "o1", "amount": 10}
    first = await c.post("/charge", json=body, headers={"Idempotency-Key": "o1"})
    second = await c.post("/charge", json=body, headers={"Idempotency-Key": "o1"})
    assert first.json()["charge_id"] == second.json()["charge_id"]
    assert second.json()["replayed"] is True
    assert (await c.get("/admin/charges")).json()["count"] == 1


async def test_scenarios():
    app, c = await make_client()
    body = {"order_id": "o", "amount": 1}

    await c.put("/admin/scenario", json={"mode": "outage"})
    assert (await c.post("/charge", json=body)).status_code == 503

    await c.put("/admin/scenario", json={"mode": "random_failures", "failure_rate": 1.0})
    assert (await c.post("/charge", json=body)).status_code == 500

    await c.put("/admin/scenario", json={"mode": "slow", "delay": 0.05})
    assert (await c.post("/charge", json=body)).status_code == 200

    await c.put("/admin/scenario", json={"mode": "normal"})
    assert (await c.post("/charge", json=body)).status_code == 200


async def test_outage_recovers_after_configured_duration():
    _, c = await make_client()
    await c.put("/admin/scenario", json={"mode": "outage", "recover_after": 0.1})
    assert (await c.post("/charge", json={"order_id": "o", "amount": 1})).status_code == 503
    await asyncio.sleep(0.15)
    assert (await c.post("/charge", json={"order_id": "o", "amount": 1})).status_code == 200
    assert (await c.get("/admin/scenario")).json()["mode"] == "normal"
