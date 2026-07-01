from __future__ import annotations

import json
import random
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

from reliability_lab.cache import ResponseCache, SharedRedisCache
from reliability_lab.circuit_breaker import CircuitBreaker
from reliability_lab.config import LabConfig, ScenarioConfig
from reliability_lab.gateway import ReliabilityGateway
from reliability_lab.metrics import RunMetrics
from reliability_lab.providers import FakeLLMProvider


def load_queries(path: str | Path = "data/sample_queries.jsonl") -> list[str]:
    queries: list[str] = []
    for line in Path(path).read_text().splitlines():
        if not line.strip():
            continue
        queries.append(json.loads(line)["query"])
    return queries


def build_gateway(config: LabConfig, provider_overrides: dict[str, float] | None = None) -> ReliabilityGateway:
    providers = []
    for p in config.providers:
        fail_rate = provider_overrides.get(p.name, p.fail_rate) if provider_overrides else p.fail_rate
        providers.append(FakeLLMProvider(p.name, fail_rate, p.base_latency_ms, p.cost_per_1k_tokens))
    breakers = {
        p.name: CircuitBreaker(
            name=p.name,
            failure_threshold=config.circuit_breaker.failure_threshold,
            reset_timeout_seconds=config.circuit_breaker.reset_timeout_seconds,
            success_threshold=config.circuit_breaker.success_threshold,
        )
        for p in config.providers
    }
    cache: ResponseCache | SharedRedisCache | None = None
    if config.cache.enabled:
        if config.cache.backend == "redis":
            cache = SharedRedisCache(
                config.cache.redis_url,
                config.cache.ttl_seconds,
                config.cache.similarity_threshold,
            )
        else:
            cache = ResponseCache(config.cache.ttl_seconds, config.cache.similarity_threshold)
    return ReliabilityGateway(providers, breakers, cache)


def calculate_recovery_time_ms(gateway: ReliabilityGateway) -> float | None:
    """Derive recovery time from circuit breaker transition logs.

    TODO(student): Implement recovery time calculation:
    1. For each breaker in gateway.breakers.values():
       - Walk breaker.transition_log entries
       - Track when circuit goes to "open" (save ts)
       - Track when circuit goes to "closed" (compute delta from open ts)
       - Recovery time = (close_ts - open_ts) * 1000 (convert to ms)
    2. Return average of all recovery times, or None if no recovery occurred.

    Each transition_log entry is a dict with keys: "from", "to", "reason", "ts"
    where "ts" is time.time() (epoch seconds).
    """
    recovery_times: list[float] = []
    for breaker in gateway.breakers.values():
        open_ts: float | None = None
        for entry in breaker.transition_log:
            if entry["to"] == "open":
                open_ts = float(entry["ts"])
            elif entry["to"] == "closed" and open_ts is not None:
                recovery_times.append((float(entry["ts"]) - open_ts) * 1000)
                open_ts = None

    if not recovery_times:
        return None
    return sum(recovery_times) / len(recovery_times)


def _evaluate_scenario(scenario: ScenarioConfig, metrics: RunMetrics) -> bool:
    """Return pass/fail for a named chaos scenario."""
    name = scenario.name
    if name == "primary_timeout_100":
        return metrics.fallback_successes > 0 and metrics.static_fallbacks == 0
    if name == "primary_flaky_50":
        return metrics.circuit_open_count > 0 and metrics.successful_requests > 0
    if name == "all_healthy":
        return metrics.availability >= 0.99 and metrics.circuit_open_count == 0
    if name == "both_providers_down":
        return metrics.static_fallbacks > 0 and metrics.circuit_open_count > 0
    return metrics.successful_requests > 0


def _record_result(metrics: RunMetrics, result: object) -> None:
    from reliability_lab.gateway import GatewayResponse

    assert isinstance(result, GatewayResponse)
    metrics.total_requests += 1
    metrics.estimated_cost += result.estimated_cost

    if result.cache_hit:
        metrics.cache_hits += 1
        metrics.estimated_cost_saved += 0.001

    if result.route == "fallback":
        metrics.fallback_successes += 1
        metrics.successful_requests += 1
    elif result.route == "static_fallback":
        metrics.static_fallbacks += 1
        metrics.failed_requests += 1
    else:
        metrics.successful_requests += 1

    if result.latency_ms > 0:
        metrics.latencies_ms.append(result.latency_ms)


def _finalize_scenario_metrics(gateway: ReliabilityGateway, metrics: RunMetrics) -> None:
    for breaker in gateway.breakers.values():
        metrics.circuit_open_count += sum(
            1 for entry in breaker.transition_log if entry["to"] == "open"
        )
    metrics.recovery_time_ms = calculate_recovery_time_ms(gateway)


def run_scenario(config: LabConfig, queries: list[str], scenario: ScenarioConfig) -> RunMetrics:
    """Run a single named chaos scenario.

    TODO(student): Implement the scenario runner:
    1. Build gateway with build_gateway(config, scenario.provider_overrides or None)
    2. Create empty RunMetrics()
    3. Loop config.load_test.requests times:
       a. Pick random query from queries
       b. Call gateway.complete(prompt)
       c. Update metrics:
          - total_requests += 1
          - estimated_cost += result.estimated_cost
          - If cache_hit: cache_hits += 1, estimated_cost_saved += 0.001
          - If route == "fallback": fallback_successes += 1, successful_requests += 1
          - If route == "static_fallback": static_fallbacks += 1, failed_requests += 1
          - Else: successful_requests += 1
          - If result.latency_ms > 0: append to latencies_ms
    4. Count circuit_open_count from breaker transition logs (entries where to == "open")
    5. Set recovery_time_ms via calculate_recovery_time_ms(gateway)
    6. Return metrics
    """
    gateway = build_gateway(config, scenario.provider_overrides or None)
    metrics = RunMetrics(concurrent_workers=config.load_test.concurrent_workers)
    workers = config.load_test.concurrent_workers

    if workers <= 1:
        for _ in range(config.load_test.requests):
            _record_result(metrics, gateway.complete(random.choice(queries)))
    else:
        with ThreadPoolExecutor(max_workers=workers) as executor:
            futures = [
                executor.submit(gateway.complete, random.choice(queries))
                for _ in range(config.load_test.requests)
            ]
            for future in as_completed(futures):
                _record_result(metrics, future.result())

    _finalize_scenario_metrics(gateway, metrics)
    return metrics


def _run_cache_comparison(config: LabConfig, queries: list[str]) -> dict[str, object]:
    """Run all_healthy once with cache on and off for side-by-side metrics."""
    baseline = ScenarioConfig(
        name="cache_comparison",
        description="Healthy providers for cache A/B comparison",
        provider_overrides={"primary": 0.0, "backup": 0.0},
    )

    with_cache = config.model_copy(deep=True)
    with_cache.cache.enabled = True
    with_cache.load_test.concurrent_workers = 1
    with_metrics = run_scenario(with_cache, queries, baseline)

    without_cache = config.model_copy(deep=True)
    without_cache.cache.enabled = False
    without_cache.load_test.concurrent_workers = 1
    without_metrics = run_scenario(without_cache, queries, baseline)

    return {
        "without_cache": {
            "latency_p50_ms": round(without_metrics.percentile(50), 2),
            "latency_p95_ms": round(without_metrics.percentile(95), 2),
            "estimated_cost": round(without_metrics.estimated_cost, 6),
            "cache_hit_rate": 0.0,
        },
        "with_cache": {
            "latency_p50_ms": round(with_metrics.percentile(50), 2),
            "latency_p95_ms": round(with_metrics.percentile(95), 2),
            "estimated_cost": round(with_metrics.estimated_cost, 6),
            "cache_hit_rate": round(with_metrics.cache_hit_rate, 4),
        },
        "cost_delta": round(without_metrics.estimated_cost - with_metrics.estimated_cost, 6),
        "latency_p50_delta_ms": round(
            without_metrics.percentile(50) - with_metrics.percentile(50), 2
        ),
    }


def _measure_recovery_time_ms(config: LabConfig) -> float:
    """Demonstrate open -> half_open -> closed recovery on a fresh breaker."""
    breaker = CircuitBreaker(
        name="recovery_probe",
        failure_threshold=config.circuit_breaker.failure_threshold,
        reset_timeout_seconds=config.circuit_breaker.reset_timeout_seconds,
        success_threshold=config.circuit_breaker.success_threshold,
    )

    def fail() -> None:
        raise RuntimeError("simulated provider failure")

    for _ in range(config.circuit_breaker.failure_threshold):
        try:
            breaker.call(fail)
        except RuntimeError:
            pass

    time.sleep(config.circuit_breaker.reset_timeout_seconds + 0.05)
    breaker.call(lambda: "recovered")
    measured = calculate_recovery_time_ms(
        ReliabilityGateway([], {"recovery_probe": breaker})
    )
    return measured if measured is not None else 0.0


def run_simulation(config: LabConfig, queries: list[str]) -> RunMetrics:
    """Run all named scenarios from config, or a default run if none defined.

    TODO(student): Add a cache vs no-cache comparison scenario.
    Extend with your own custom scenarios (e.g., cost cap near limit).
    """
    if not config.scenarios:
        default_scenario = ScenarioConfig(name="default", description="baseline run")
        metrics = run_scenario(config, queries, default_scenario)
        metrics.scenarios = {"default": "pass" if metrics.successful_requests > 0 else "fail"}
        return metrics

    combined = RunMetrics(concurrent_workers=config.load_test.concurrent_workers)
    for scenario in config.scenarios:
        result = run_scenario(config, queries, scenario)

        passed = _evaluate_scenario(scenario, result)
        combined.scenarios[scenario.name] = "pass" if passed else "fail"
        combined.scenario_details[scenario.name] = {
            "availability": round(result.availability, 4),
            "fallback_success_rate": round(result.fallback_success_rate, 4),
            "cache_hit_rate": round(result.cache_hit_rate, 4),
            "circuit_open_count": result.circuit_open_count,
            "recovery_time_ms": result.recovery_time_ms,
            "static_fallbacks": result.static_fallbacks,
            "fallback_successes": result.fallback_successes,
        }

        combined.total_requests += result.total_requests
        combined.successful_requests += result.successful_requests
        combined.failed_requests += result.failed_requests
        combined.fallback_successes += result.fallback_successes
        combined.static_fallbacks += result.static_fallbacks
        combined.cache_hits += result.cache_hits
        combined.circuit_open_count += result.circuit_open_count
        combined.estimated_cost += result.estimated_cost
        combined.estimated_cost_saved += result.estimated_cost_saved
        combined.latencies_ms.extend(result.latencies_ms)
        if result.recovery_time_ms is not None:
            if combined.recovery_time_ms is None:
                combined.recovery_time_ms = result.recovery_time_ms
            else:
                combined.recovery_time_ms = (combined.recovery_time_ms + result.recovery_time_ms) / 2

    combined.cache_comparison = _run_cache_comparison(config, queries)
    combined.recovery_time_ms = _measure_recovery_time_ms(config)
    return combined
