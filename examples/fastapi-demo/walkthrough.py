"""Drives the running demo and narrates what the resilience layer does.

Start both services first (see README), then:  python walkthrough.py
"""

from __future__ import annotations

import os
import sys
import time

import httpx

ORDER = os.getenv("ORDER_URL", "http://localhost:8000")
PAYMENT = os.getenv("PAYMENT_URL", "http://localhost:8001")
http = httpx.Client(timeout=30)
confirmed_ids: set[str] = set()
pending_ids: set[str] = set()


def scenario(**body) -> None:
    http.put(f"{PAYMENT}/admin/scenario", json=body).raise_for_status()
    print(f"\n>>> payment scenario: {body}")


def order() -> dict:
    t0 = time.perf_counter()
    resp = http.post(f"{ORDER}/orders", json={"item": "book", "amount": 25})
    ms = (time.perf_counter() - t0) * 1000
    body = resp.json()
    print(f"  HTTP {resp.status_code}  {body['status']:<16} circuit={body.get('circuit', '-'):<9} "
          f"{ms:7.0f} ms  {body.get('reason', '')}")
    (confirmed_ids if body["status"] == "confirmed" else pending_ids).add(body["order_id"])
    return body


def show_metrics() -> None:
    m = http.get(f"{ORDER}/resilience").json()["metrics"]
    print(f"  metrics: requests={m['requests']} ok={m['successes']} failed={m['failures']} "
          f"retries={m['retries']} timeouts={m['timeouts']} rejected={m['rejections']} "
          f"fallbacks={m['fallbacks']} transitions={m['transitions']}")


def main() -> int:
    try:
        http.get(f"{ORDER}/resilience").raise_for_status()
        http.get(f"{PAYMENT}/health").raise_for_status()
    except httpx.HTTPError as exc:
        print(f"Could not reach the demo services ({exc}). Start them first; see the README.")
        return 1

    scenario(mode="normal")
    print("1. Normal operation")
    for _ in range(3):
        order()

    scenario(mode="random_failures", failure_rate=0.5)
    print("2. Flaky payment: retries (with idempotency keys) hide most failures")
    for _ in range(6):
        order()
    show_metrics()

    scenario(mode="outage", recover_after=12)
    print("3. Outage: watch the circuit open, then calls fail fast (note the latency drop)")
    for _ in range(6):
        order()
    show_metrics()

    print("4. Payment recovers after 12s. The circuit probes after its 5s recovery timeout.")
    deadline = time.time() + 30
    while time.time() < deadline:
        body = order()
        if body["status"] == "confirmed":
            break
        time.sleep(1.5)
    show_metrics()

    scenario(mode="slow", delay=3)
    print("5. Slow payment: each attempt is cut off at 1s, the whole call at 3s")
    for _ in range(3):
        order()
    show_metrics()

    scenario(mode="normal")
    charged = [c["order_id"] for c in http.get(f"{PAYMENT}/admin/charges").json()["charges"]]
    print(f"\nSummary: {len(confirmed_ids)} orders confirmed, {len(pending_ids)} left payment_pending.")
    print(f"Payment recorded {len(charged)} charges; duplicate charges: {len(charged) - len(set(charged))} "
          "(retries reuse the idempotency key).")
    paid_but_pending = set(charged) & pending_ids
    if paid_but_pending:
        print(f"Note: {len(paid_but_pending)} 'pending' order(s) were in fact charged: the slow Payment Service "
              "finished after we gave up waiting.\nThis is why a pending order must be reconciled later "
              "rather than assumed unpaid (see README, Limitations).")
    return 0


if __name__ == "__main__":
    sys.exit(main())
