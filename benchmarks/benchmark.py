"""Micro-benchmarks. Prints numbers for *your* machine; nothing here is pre-recorded.

    python benchmarks/benchmark.py                 # both scenarios
    python benchmarks/benchmark.py overhead -n 200000
    python benchmarks/benchmark.py dead-dependency -n 100
"""

from __future__ import annotations

import argparse
import asyncio
import statistics
import time

from resilience import CircuitOpenError, Policy, Resilient, ResilienceTimeoutError


async def noop() -> int:
    return 1


async def overhead(n: int, repeats: int = 5) -> None:
    """Per-call cost of the wrapper around a function that does no work."""
    configs = {
        "direct await (baseline)": None,
        "breaker only (no timeout)": Policy(timeout=None),
        "breaker + timeout": Policy(timeout=5.0),
        "breaker + timeout + attempt timeout": Policy(timeout=5.0, attempt_timeout=1.0),
    }
    print(f"\n[overhead] {n:,} sequential calls of an empty coroutine, best of {repeats} runs")
    for label, policy in configs.items():
        target = noop if policy is None else Resilient("bench", policy).call
        runs = []
        for _ in range(repeats):
            start = time.perf_counter()
            for _ in range(n):
                await (noop() if policy is None else target(noop))
            runs.append((time.perf_counter() - start) / n * 1e6)
        print(f"  {label:<40} {min(runs):8.2f} us/call  (median {statistics.median(runs):.2f})")


async def dead_dependency(n: int, timeout: float = 0.05) -> None:
    """Calls to a dependency that hangs forever, with and without the circuit breaker."""
    print(f"\n[dead-dependency] {n} sequential calls, dependency never answers, timeout={timeout}s")
    for label, threshold in (("timeout only", None), ("timeout + breaker (threshold 5)", 5)):
        reached = 0

        async def hang() -> None:
            nonlocal reached
            reached += 1
            await asyncio.sleep(3600)

        r = Resilient("dead", Policy(timeout=timeout, circuit_breaker_threshold=threshold, recovery_timeout=3600))
        outcomes = {"timeout": 0, "rejected": 0}
        latencies = []
        start = time.perf_counter()
        for _ in range(n):
            t0 = time.perf_counter()
            try:
                await r.call(hang)
            except ResilienceTimeoutError:
                outcomes["timeout"] += 1
            except CircuitOpenError:
                outcomes["rejected"] += 1
            latencies.append(time.perf_counter() - t0)
        total = time.perf_counter() - start
        latencies.sort()
        print(
            f"  {label:<34} total {total:6.2f}s | reached dependency {reached:>4} | "
            f"timeouts {outcomes['timeout']:>4} | rejected {outcomes['rejected']:>4} | "
            f"median latency {statistics.median(latencies) * 1000:8.3f} ms"
        )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    parser.add_argument("scenario", nargs="?", choices=["overhead", "dead-dependency", "all"], default="all")
    parser.add_argument("-n", type=int, help="number of calls (default: 100000 overhead, 100 dead-dependency)")
    args = parser.parse_args()
    if args.scenario in ("overhead", "all"):
        asyncio.run(overhead(args.n or 100_000))
    if args.scenario in ("dead-dependency", "all"):
        asyncio.run(dead_dependency(args.n or 100))


if __name__ == "__main__":
    main()
