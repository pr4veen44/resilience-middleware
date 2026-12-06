# resilience-middleware

A small, dependency-light Python library that keeps your backend alive when the services it depends on are slow, flaky, or down. It combines **timeouts, retries with exponential backoff and jitter, a circuit breaker, and fallbacks** behind one call:

```python
result = await payment.call(payment_client.process_payment, payment_data)
```

The core library depends only on `asyncio` and Pydantic. It knows nothing about FastAPI, HTTP, or any particular client library. A FastAPI demo (Order Service → Payment Service) shows it working against simulated outages.

## Table of contents

- [Problem statement](#problem-statement)
- [How cascading failures occur](#how-cascading-failures-occur)
- [How the middleware solves it](#how-the-middleware-solves-it)
- [Architecture](#architecture)
- [Features](#features)
- [Installation](#installation)
- [Quick start](#quick-start)
- [API usage](#api-usage)
- [Demo](#demo)
- [Testing](#testing)
- [Benchmark methodology](#benchmark-methodology)
- [Design decisions](#design-decisions)
- [Limitations and future improvements](#limitations-and-future-improvements)
- [Project layout](#project-layout)

## Problem statement

Almost every backend calls other services: payments, inventory, auth, a search cluster. Those calls will sometimes be slow, return errors, or not return at all. Without protection, a single unhealthy dependency can take down the services that call it, even though those services are perfectly healthy themselves.

## How cascading failures occur

1. **Payment gets slow** (say, a database lock). Requests to it now take 30 seconds instead of 50 ms.
2. **Order Service holds on to every in-flight request** while it waits. Connections, tasks, and memory pile up in proportion to the incoming traffic.
3. **Clients time out and retry**, multiplying the load on an already struggling Payment Service (a *retry storm*), which makes recovery slower.
4. **Order Service runs out of capacity.** Now *it* is slow or down, including for requests that never needed payments, such as browsing orders.
5. **Whatever calls Order Service starts failing the same way.** The failure has cascaded up the call chain.

The root problem: **waiting on something that is failing is expensive, and trying again immediately makes it worse.**

## How the middleware solves it

| Mechanism | What it prevents |
|---|---|
| **Timeout** | Requests piling up behind a hung dependency. Every call has a bounded cost. |
| **Retry + backoff + jitter** | Transient blips (a dropped connection, one 503) becoming user-visible errors, *without* synchronized retry storms. |
| **Circuit breaker** | Hammering a dependency that is clearly down. After N consecutive failures calls are rejected instantly (no network involved), and the dependency gets breathing room to recover. |
| **Fallback** | A dependency failure becoming a total failure. The caller can degrade gracefully, honestly. |

## Architecture

```mermaid
flowchart LR
    Client([Client]) --> Order

    subgraph OrderSvc[Order Service - FastAPI]
        Order[POST /orders] --> R

        subgraph R[Resilient 'payment-service']
            direction TB
            FB[Fallback] --> DL[Overall deadline<br/>policy.timeout]
            DL --> RT[Retry loop<br/>backoff + jitter]
            RT --> CB{Circuit breaker<br/>CLOSED / OPEN / HALF_OPEN}
            CB -->|allowed| AT[Attempt timeout]
            CB -.->|rejected: CircuitOpenError| RT
        end
    end

    AT --> Pay[Payment Service<br/>simulated failures]
    R -.-> M[(Metrics<br/>/metrics, /resilience)]
```

Order of layers for a single `call`, outermost first:

1. **Fallback** only sees the final outcome (after retries, timeouts, rejections).
2. **Overall deadline** (`timeout`) is shared by *all* attempts and backoff sleeps.
3. **Retry loop** re-runs the attempt for retryable errors.
4. **Circuit breaker** is consulted on *every attempt*. Once it opens mid-retry, the next attempt is rejected and, because rejections are never retried, the loop ends immediately.
5. **Attempt timeout** limits one attempt, capped by whatever budget remains.

Circuit breaker states:

```mermaid
stateDiagram-v2
    [*] --> CLOSED
    CLOSED --> OPEN: failure_threshold consecutive failures
    OPEN --> HALF_OPEN: recovery_timeout elapsed
    HALF_OPEN --> CLOSED: all probe calls succeed
    HALF_OPEN --> OPEN: any probe call fails
```

## Features

**Circuit breaker**
- Three states with automatic transitions, configurable `failure_threshold` (consecutive failures) and `recovery_timeout`.
- In HALF_OPEN only `half_open_max_calls` probe calls are admitted; the rest are rejected.
- Safe to share across threads and asyncio tasks (a lock around short, non-awaiting critical sections).
- Rejections raise `CircuitOpenError` (with `.retry_after`). `breaker.snapshot()` / `resilient.status()` expose state for debugging.
- Cancelled calls are never counted as failures, and a cancelled probe gives its slot back.
- Only exceptions in `trip_on` count as dependency failures. A 404 or "card declined" shows the service is *healthy* and does not trip the breaker.

**Retry with exponential backoff**
- `retries` extra attempts; delay = `min(backoff_max, backoff_base * backoff_factor^(n-1))` with *full jitter* (a uniform random value between 0 and that ceiling) so clients don't retry in lockstep.
- `retry_on` selects which exceptions are retryable.
- `asyncio.CancelledError` is never swallowed, including during backoff sleeps.
- **Non-idempotent calls are not retried by default** (see [Design decisions](#design-decisions)).

**Timeout**
- `timeout` is an overall budget for the call including retries; `attempt_timeout` limits each attempt.
- Timed-out work is cancelled in place, so `finally` blocks and `async with` cleanup in your function run before the error is raised.
- A `TimeoutError` raised *by your own code* (e.g. an HTTP client's) is not mistaken for ours.
- No retry is started if its backoff would outlast the remaining budget.
- Raises `ResilienceTimeoutError` (a `TimeoutError` subclass) with `.scope` of `"attempt"` or `"overall"`.

**Fallback**
- `Fallback.static(value)` or `Fallback(handler)`, where `handler(exc, *args, **kwargs)` may be sync or async.
- `handles=(...)` restricts which errors trigger it; everything else propagates.
- Fallbacks should be *honest*: for critical operations return an explicit "pending", never a fake success.

**Metrics** (`resilient.metrics.snapshot()`)

Total requests, successes, failures, retries, timeouts, requests rejected by an open circuit, fallbacks served, and circuit state transitions (e.g. `{"closed->open": 1}`). The demo exposes them in Prometheus format at `/metrics`; the core library has no Prometheus dependency.

## Installation

Requires Python 3.12+.

```bash
git clone https://github.com/<your-username>/resilience-middleware.git
cd resilience-middleware
python -m venv .venv && source .venv/bin/activate

pip install -e .              # library only (depends on pydantic)
pip install -e ".[dev]"       # + FastAPI demo dependencies and test tooling
```

`httpx` is not a dependency of the library itself; it is only used by the demo and tests.

## Quick start

```python
import asyncio
from resilience import Resilient, Policy

payment = Resilient(
    name="payment-service",
    policy=Policy(
        timeout=2.0,                    # whole call, retries included
        retries=3,
        idempotent=True,                # allow retries (see note below)
        circuit_breaker_threshold=5,    # open after 5 consecutive failures
        recovery_timeout=5.0,           # probe again after 5 seconds
    ),
)

async def main():
    result = await payment.call(payment_client.process_payment, payment_data)

asyncio.run(main())
```

> **Why `idempotent=True`?** With `retries=3` alone, nothing is retried: a library cannot know whether repeating *your* call is safe (charging a card twice is not). Declare it when it is, ideally because the operation carries an idempotency key.

Create **one `Resilient` per dependency** and share it, since the circuit breaker's memory lives in the instance.

## API usage

### Policy

All options are validated by Pydantic and immutable.

| Option | Default | Meaning |
|---|---|---|
| `timeout` | `10.0` | Overall budget (seconds) for one call including retries. `None` = unlimited. |
| `attempt_timeout` | `None` | Limit for a single attempt. Set this if you retry; otherwise a hung attempt eats the whole budget. |
| `retries` | `0` | Extra attempts after the first. |
| `idempotent` | `False` | Retries only happen when this is `True`. |
| `backoff_base` / `backoff_factor` / `backoff_max` | `0.1` / `2.0` / `30.0` | Exponential backoff shape. |
| `jitter` | `True` | Full jitter on each backoff delay. |
| `retry_on` | `(Exception,)` | Exceptions worth retrying. |
| `circuit_breaker_threshold` | `5` | Consecutive failures that open the circuit. `None` disables the breaker. |
| `recovery_timeout` | `30.0` | Seconds the circuit stays open. |
| `half_open_max_calls` | `1` | Probe calls allowed (and required to succeed) in HALF_OPEN. |
| `trip_on` | `(Exception,)` | Exceptions that count as dependency failures. |

### Decorator

```python
@payment.protect
async def charge(order_id: str, amount: float) -> dict: ...

# Per-function overrides:
@payment.protect(idempotent=True, fallback=Fallback.static({"balance": None}))
async def get_balance(account_id: str) -> dict: ...
```

### Handling errors

```python
from resilience import CircuitOpenError, ResilienceTimeoutError

try:
    await payment.call(charge, order_id, amount)
except CircuitOpenError as exc:
    ...  # failed fast; exc.retry_after says when probing resumes
except ResilienceTimeoutError as exc:
    ...  # exc.scope: "attempt" or "overall"
except ConnectionError:
    ...  # retries exhausted: the last underlying error is re-raised unchanged
```

### Fallback

```python
from resilience import Fallback, ResilienceError

def pending(exc, order_id, amount):
    # Do NOT claim the payment succeeded. Say what is actually true.
    return {"status": "pending", "reason": type(exc).__name__}

payment = Resilient(
    "payment-service", policy,
    fallback=Fallback(pending, handles=(ConnectionError, ResilienceError)),
)
```

### Inspecting state and metrics

```python
payment.breaker.state          # State.CLOSED / OPEN / HALF_OPEN
payment.status()               # {"circuit": {...}, "metrics": {...}}
payment.metrics.snapshot()     # {"requests": 120, "retries": 9, "rejections": 14, ...}
```

The circuit breaker is also usable on its own: `with breaker.guard(): await call()`.

## Demo

Two FastAPI services in `examples/fastapi-demo/`:

- **Payment Service** (`:8001`): a payment API you can break on demand.
- **Order Service** (`:8000`): `POST /orders` charges the Payment Service through `Resilient`. Retries are enabled because each charge carries an `Idempotency-Key` (the order id) that the Payment Service de-duplicates on.

### Run locally

```bash
pip install -e ".[demo]"
cd examples/fastapi-demo

# terminal 1
uvicorn payment_service:app --port 8001
# terminal 2
uvicorn order_service:app --port 8000
# terminal 3: scripted tour of every behaviour (about a minute)
python walkthrough.py
```

### Run with Docker

```bash
docker compose up --build                          # order :8000, payment :8001
docker compose --profile monitoring up --build     # + Prometheus on :9090
```

### Try it by hand

```bash
# happy path
curl -X POST localhost:8000/orders -H 'content-type: application/json' -d '{"item":"book","amount":25}'

# break Payment (modes: normal | random_failures | slow | outage)
curl -X PUT localhost:8001/admin/scenario -H 'content-type: application/json' \
     -d '{"mode":"outage","recover_after":15}'     # heals itself after 15s
curl -X PUT localhost:8001/admin/scenario -H 'content-type: application/json' \
     -d '{"mode":"random_failures","failure_rate":0.5}'
curl -X PUT localhost:8001/admin/scenario -H 'content-type: application/json' \
     -d '{"mode":"slow","delay":3}'

curl localhost:8000/resilience     # circuit state + counters
curl localhost:8000/metrics        # Prometheus format
curl localhost:8001/admin/charges  # what Payment really charged
```

### What you will see

| Scenario | Behaviour |
|---|---|
| Normal | `201 confirmed` |
| Random failures | Retries hide most failures; occasionally all attempts fail and the order is `202 payment_pending` |
| Outage | A few slow failures, then the circuit opens and responses come back in about a millisecond with `reason: CircuitOpenError` |
| Recovery | After `recovery_timeout` one probe is let through. If Payment is healthy the circuit closes; if not it reopens |
| Slow | Each attempt is cut off at `attempt_timeout` (1 s); the call as a whole at `timeout` (3 s) |
| Card declined (amount > 10,000) | `402`: not retried, does not trip the breaker |

When Payment is unavailable the Order Service **accepts the order but reports it as `payment_pending`**. It never says `confirmed` for money that has not been confirmed as moved.

## Testing

```bash
pip install -e ".[dev]"
pytest
```

The suite uses `pytest` and `pytest-asyncio` (auto mode), with fake clocks and simulated failures in place of real services. Unit tests cover circuit breaker transitions (including thread-safety and concurrent half-open probes), retry counts, backoff arithmetic and jitter bounds, timeouts and cleanup on cancellation, fallbacks, concurrent calls, caller cancellation, and recovery after failures. Integration tests run the real Order and Payment apps wired together in-process (no sockets), covering normal operation, retries, circuit opening, instant rejection, recovery, slow responses, declined payments, and the Prometheus endpoint.

## Benchmark methodology

`benchmarks/benchmark.py` measures two things on *your* machine. No results are included here because numbers from someone else's hardware are not meaningful.

```bash
python benchmarks/benchmark.py                      # both
python benchmarks/benchmark.py overhead -n 200000
python benchmarks/benchmark.py dead-dependency -n 100
```

1. **Overhead:** per-call cost of `Resilient.call` around an empty coroutine, compared with awaiting the coroutine directly, for several policies (breaker only, + overall timeout, + attempt timeout). It runs N sequential calls, repeats five times, and reports best and median microseconds per call. This is a worst case: real calls do I/O that costs far more than the wrapper.
2. **Dead dependency:** N sequential calls to a function that never returns, once with only a timeout and once with timeout + circuit breaker. It reports total time, how many calls reached the dependency, how many timed out or were rejected, and median latency. This shows what the breaker is for: shedding load and latency once a dependency is known to be down.

Caveats: single process, single event loop, sequential calls, no network. It measures library overhead and failure behaviour, not end-to-end throughput.

## Design decisions

- **Retries are opt-in per operation (`idempotent`).** Silently retrying a non-idempotent call such as a payment can duplicate its effect. The demo makes retries safe with an idempotency key.
- **The breaker sits inside the retry loop**, so a retry storm ends the moment the circuit opens, and each attempt gives the breaker information.
- **Consecutive-failure counting** (not a sliding window or failure rate): simple to reason about and test.
- **Errors are classified.** `trip_on` and `retry_on` let business errors (404, declined card) pass without tripping or retrying.
- **Original exceptions propagate.** When retries run out you get the last real error, not a wrapper.
- **`Resilient` per dependency, state in memory.** The breaker is local to a process.

## Limitations and future improvements

- **A timeout does not mean the operation did not happen.** The demo shows it: a slow Payment Service can finish a charge after the Order Service has given up, leaving an order `payment_pending` that was in fact paid. Idempotency keys prevent double-charging, but pending orders still need a reconciliation job, which the demo does not include.
- **Circuit state is per process.** Several replicas each learn about an outage independently; there is no shared state.
- **Failure counting is consecutive-only.** No sliding window, failure-rate threshold, or slow-call threshold.
- **No bulkhead / concurrency limit** and no rate limiting or retry budget across calls. Retries are bounded per call only.
- **Async only.** There is no sync (`requests`-style) interface.
- **The fallback's result is indistinguishable from a real one** unless you mark it yourself (the demo uses a `status` field).
- **Metrics are plain counters.** No latency histograms; Prometheus export lives in the demo only.
- **No CI configuration yet.**

Ideas: sliding-window breaker, OpenTelemetry hooks, a retry budget, a bulkhead, a sync wrapper, an HTTP-client integration (e.g. an `httpx` transport), and a background reconciler for the demo.

## Project layout

```
resilience-middleware/
├── src/resilience/
│   ├── client.py       # Resilient: ties everything together (call, protect, status)
│   ├── policy.py       # Policy: validated configuration
│   ├── breaker.py      # CircuitBreaker, State
│   ├── retry.py        # Backoff, retry_async
│   ├── timeout.py      # with_timeout
│   ├── fallback.py     # Fallback
│   ├── metrics.py      # Metrics counters
│   └── exceptions.py   # CircuitOpenError, ResilienceTimeoutError
├── tests/{unit,integration}/
├── examples/fastapi-demo/   # payment_service.py, order_service.py, walkthrough.py
├── benchmarks/benchmark.py
├── Dockerfile  docker-compose.yml  pyproject.toml
```
