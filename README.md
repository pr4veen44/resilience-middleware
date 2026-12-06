# Resilience Middleware

A lightweight Python library that helps backend services handle failures in their downstream dependencies using circuit breakers, retries, timeouts, and fallbacks.

## Overview

Backend applications often depend on external services such as payment gateways, databases, and APIs. When these services become slow or unavailable, failures can propagate to the application itself.

This project provides a simple resilience layer that helps prevent cascading failures and allows applications to handle dependency failures more gracefully.

## Features

- **Circuit Breaker** – Temporarily blocks requests to failing services and automatically checks for recovery.
- **Retry with Exponential Backoff** – Retries transient failures with increasing delays and random jitter.
- **Timeout Handling** – Prevents requests from waiting indefinitely for slow dependencies.
- **Fallback Strategies** – Provides alternative responses when a dependency is unavailable.
- **Configurable Policies** – Combine resilience mechanisms with customizable settings.
- **Metrics** – Track requests, failures, retries, timeouts, fallbacks, and circuit breaker transitions.

## How It Works

The middleware sits between your application and downstream services, handling failures and improving reliability through timeouts, retries, circuit breaking, and fallback responses.

**Request Flow:**

1. An incoming request reaches the resilience middleware.
2. The circuit breaker checks whether the downstream service is available for calls.
3. If the circuit is open, the middleware returns a fallback or error.
4. Otherwise, it calls the downstream service.
5. If the call succeeds, the response is returned to the application.
6. If the call fails or times out, the middleware retries with backoff if attempts remain.
7. If all retries fail, the fallback is executed or an error is returned.

### Key Features

- **Timeouts** prevent slow downstream services from holding requests indefinitely.
- **Retries** attempt failed requests again with backoff.
- **Circuit Breaker** stops calls to an unhealthy service and allows recovery checks after a cooldown.
- **Fallback** provides an alternative response or returns an error when recovery fails.

## Tech Stack

- Python
- asyncio
- Pydantic
- FastAPI
- pytest
- httpx
- Docker
- Prometheus

## Usage

```python
from resilience import Resilient, Policy

payment = Resilient(
    name="payment-service",
    policy=Policy(
        timeout=2.0,
        retries=3,
        idempotent=True,
        circuit_breaker_threshold=5,
        recovery_timeout=5.0,
    ),
)

result = await payment.call(
    payment_client.process_payment,
    payment_data,
)
```

The library applies configured resilience policies to the function call without requiring changes to the underlying business logic.

## Demo

The project includes a FastAPI demonstration with two services:

- **Order Service** – Processes orders and calls the payment service through the middleware.
- **Payment Service** – Simulates normal operation, random failures, slow responses, and complete outages.

The demo shows how the middleware handles failures, opens the circuit breaker, and resumes requests when the dependency recovers.

## Running the Demo

```bash
pip install -e ".[demo]"

cd examples/fastapi-demo
```

Start the Payment Service:

```bash
uvicorn payment_service:app --port 8001
```

Start the Order Service in another terminal:

```bash
uvicorn order_service:app --port 8000
```

Run the demo walkthrough:

```bash
python walkthrough.py
```

## Testing

Run the test suite:

```bash
pip install -e ".[dev]"
pytest
```

Tests cover circuit breaker transitions, retry behavior, timeouts, fallbacks, concurrent calls, cancellation, and recovery scenarios.

## Benchmarking

The project includes benchmark scripts to measure:

- Middleware overhead
- Request latency
- Failure handling behavior
- Circuit breaker effectiveness during dependency outages

Benchmarks can be run locally to evaluate performance under different scenarios.

## Project Structure

```text
resilience-middleware/
├── src/
│   └── resilience/
│       ├── client.py
│       ├── policy.py
│       ├── breaker.py
│       ├── retry.py
│       ├── timeout.py
│       ├── fallback.py
│       ├── metrics.py
│       └── exceptions.py
├── tests/
│   ├── unit/
│   └── integration/
├── examples/
│   └── fastapi-demo/
├── benchmarks/
├── README.md
├── pyproject.toml
├── Dockerfile
└── docker-compose.yml
```

## Limitations

- Circuit breaker state is maintained per process.
- Only asynchronous functions are supported.
- No bulkhead isolation or distributed circuit breaker state.
- Advanced monitoring and tracing integrations are not included.

## Future Improvements

- Bulkhead isolation
- Sliding-window circuit breaker
- OpenTelemetry integration
- Distributed resilience policies
- Additional HTTP client integrations