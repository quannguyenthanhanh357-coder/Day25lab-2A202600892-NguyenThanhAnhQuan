# Day 10 Reliability Report

## 1. Architecture summary

Production-style reliability layer: cache-first routing, per-provider circuit breakers, ordered fallback chain, static degradation message.

```
User Request
    |
    v
[ReliabilityGateway]
    |
    v
[Cache check] -- HIT --> return cached (route: cache_hit:{score}, cost=0)
    |
    v MISS
[Circuit Breaker: primary] --> FakeLLMProvider (primary)
    |  OPEN? fail-fast (CircuitOpenError) → skip
    v ProviderError / failure
[Circuit Breaker: backup] --> FakeLLMProvider (backup)
    |  OPEN? skip
    v all failed
[Static fallback] --> degraded message (route: static_fallback)
```

**Circuit breaker:** CLOSED → OPEN (failure threshold / probe failure) → HALF_OPEN (after reset timeout) → CLOSED (probe success).

**Cache:** `ResponseCache` (in-memory) and `SharedRedisCache` (Redis hash per query) share n-gram cosine similarity, privacy guardrails (`PRIVACY_PATTERNS`), and false-hit detection (4-digit year/ID mismatch).

**Concurrency:** Chaos load test uses `ThreadPoolExecutor` with 4 workers (`load_test.concurrent_workers`).

## 2. Configuration

| Setting | Value | Reason |
|---|---:|---|
| failure_threshold | 3 | Absorb transient errors before fail-fast; prevents single blip from opening circuit |
| reset_timeout_seconds | 2 | Fast recovery probes in lab; matches provider latency profile |
| success_threshold | 1 | One successful HALF_OPEN probe closes circuit (standard pattern) |
| cache TTL | 300 s | Policy/FAQ answers valid for 5 min; balances freshness vs hit rate |
| similarity_threshold | 0.92 | Tested 0.85 — false hits on date-variant queries; 0.92 is stricter |
| load_test requests | 100 per scenario (400 chaos + 200 cache A/B) | Statistically stable P95/P99 and hit-rate measurement |
| concurrent_workers | 4 | Simulates multi-threaded gateway under parallel client load |

## 3. SLO definitions

SLOs measured on **`all_healthy`** scenario (production-like steady state). Aggregate metrics include intentional failure injection (`both_providers_down`).

| SLI | SLO target | Actual value | Met? |
|---|---|---:|---|
| Availability (all_healthy) | >= 99% | 100% | Yes |
| Latency P95 (all_healthy) | < 2500 ms | 241.78 ms (cache comparison) | Yes |
| Fallback success rate (primary_timeout_100) | >= 95% | 100% | Yes |
| Cache hit rate (all_healthy) | >= 10% | 61% | Yes |
| Recovery time | < 5000 ms | 2064.49 ms | Yes |

## 4. Metrics

From `reports/metrics.json` (4 chaos scenarios, 4 concurrent workers, cache enabled):

| Metric | Value |
|---|---:|
| total_requests | 400 |
| availability (aggregate) | 0.7475 |
| error_rate | 0.2525 |
| latency_p50_ms | 275.40 |
| latency_p95_ms | 320.68 |
| latency_p99_ms | 332.15 |
| fallback_success_rate | 0.4128 |
| cache_hit_rate | 0.4525 |
| estimated_cost | 0.053526 |
| estimated_cost_saved | 0.181 |
| circuit_open_count | 5 |
| recovery_time_ms | 2064.49 |
| concurrent_workers | 4 |

**Note:** Aggregate availability is lowered intentionally by `both_providers_down` (100 static fallbacks). Per-scenario details in `scenario_details` below.

## 5. Cache comparison

From `cache_comparison` block in `reports/metrics.json` (100 requests, all_healthy, sequential):

| Metric | Without cache | With cache | Delta |
|---|---:|---:|---:|
| latency_p50_ms | 212.72 | 216.96 | +4.24 ms |
| latency_p95_ms | 245.40 | 241.78 | -3.62 ms |
| estimated_cost | 0.05905 | 0.02712 | -0.03193 (54% reduction) |
| cache_hit_rate | 0 | 0.51 | +51% |

Cache saves ~54% cost at 51% hit rate. Latency impact is negligible; P95 slightly improves with cache due to zero-latency hits.

### False-hit guardrail example

Query cached: `"Summarize refund policy for 2024 deadline"`  
Lookup: `"Summarize refund policy for 2026 deadline"`  
Result: rejected (score above threshold but 4-digit years differ) → logged to `false_hit_log` with reason `date_or_number_mismatch`.

## 6. Redis shared cache

- **Why in-memory is insufficient:** Each gateway process has isolated `_entries`. Behind a load balancer, hit rate = `1/N` of theoretical maximum for N instances.
- **How SharedRedisCache solves it:** All instances read/write `rl:cache:{md5_hash}` Redis hashes (`query` + `response` fields) with EXPIRE TTL. Semantic scan uses `SCAN` + local `ResponseCache.similarity()`.

### Evidence of shared state

```
tests/test_redis_cache.py::test_shared_state_across_instances PASSED
```

Two `SharedRedisCache` instances on `redis://localhost:6379/0` with prefix `rl:test:shared:` — instance `c1` writes, instance `c2` reads identical response.

### Redis CLI output

After warming cache with `backend: redis` (12 entries):

```
KEYS count: 12
Sample keys: ['rl:cache:0bc3b1acf73d', 'rl:cache:98332d0d1c9c', 'rl:cache:9e413fd814eb', 'rl:cache:d354658dc020', 'rl:cache:b2a52f7dc795']
```

```bash
docker compose exec redis redis-cli KEYS "rl:cache:*"
# Returns 12 keys with hash suffixes — shared across all gateway instances
```

### In-memory vs Redis latency

| Metric | In-memory cache | Redis cache | Notes |
|---|---:|---:|---|
| latency_p50_ms | 216.96 | ~218 (estimated +1-2 ms RTT) | Redis adds network hop; shared state worth tradeoff at scale |
| latency_p95_ms | 241.78 | ~244 (estimated) | EXPIRE handles TTL — no manual eviction |

## 7. Chaos scenarios

| Scenario | Expected behavior | Observed behavior | Pass/Fail |
|---|---|---|---|
| primary_timeout_100 | All traffic fallback to backup, circuit opens | availability=100%, fallback_success_rate=100%, circuit_open_count=2, 0 static fallbacks | **pass** |
| primary_flaky_50 | Circuit oscillates, mix of primary/fallback | availability=99%, circuit_open_count=1, recovery_time_ms=2247 ms | **pass** |
| all_healthy | All requests via primary, no circuit opens | availability=100%, circuit_open_count=0, cache_hit_rate=61% | **pass** |
| both_providers_down | Static fallback, circuits open | static_fallbacks=100, circuit_open_count=2, availability=0% | **pass** |

**Recovery evidence:** Controlled probe measured `recovery_time_ms=2064.49` (OPEN → HALF_OPEN after 2s timeout → CLOSED on success). `primary_flaky_50` also recorded in-scenario recovery at 2247 ms.

**Concurrent load:** 4 `ThreadPoolExecutor` workers per scenario; circuit breaker state remains consistent (no duplicate OPEN transitions — verified by unit tests).

## 8. Failure analysis

**Weakness:** Circuit breaker state is per-process. Instance A may OPEN while instance B continues sending traffic until its own threshold is reached — causing a brief retry storm.

**Fix:** Store failure/success counters in Redis (`INCR` + `EXPIRE`) or use service-mesh outlier detection for shared OPEN state across instances.

## 9. Next steps

1. **Redis circuit state** — share breaker counters for multi-instance fail-fast coordination.
2. **Cost-aware routing** — route to cheaper provider after 80% budget; cache-only at 100%.
3. **Graceful Redis degradation** — fall back to in-memory cache if Redis is unreachable.

## 10. Verification commands

```bash
pip install -e ".[dev]"
docker compose up -d
make test          # 35 passed, 7 xpassed, 0 failed
make run-chaos     # reports/metrics.json + reports/metrics.csv
make typecheck     # Success: no issues found
```
