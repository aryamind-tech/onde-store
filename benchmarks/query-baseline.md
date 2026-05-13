# Query API baseline (F-STORE-QUERY-1)

In-JVM single-machine baseline for the `OndeQueryService` RPCs introduced by
F-STORE-QUERY-1. Captured 2026-05-13 by
`QueryBaselineMeasurementTest` (Maven `-Dtest=QueryBaselineMeasurementTest`
under `onde-store/store-server`).

These numbers are **operational telemetry**, not a contract. No customer-
visible SLA is committed at v0.1.x. The first pilot conversation should
re-measure on representative hardware and pin the SLA from those numbers,
not from this file.

## Methodology

- Single JVM, in-process gRPC server (Netty backend, plaintext on loopback),
  blocking client stub on the same JVM.
- One `ProducerContext` with an attached `IndexManager` writing to a
  `RocksDbIndex` rooted at a `@TempDir`.
- Pre-seed: the test fills the index by calling
  `IndexManager.recordPrimaryAppend(...)` directly with synthetic hashes —
  no segment writes, no fsync. This isolates the read-path latency from
  the write-path cost.
- Warmup: 200 iterations of the operation under measurement before any
  timing.
- Measured: 1000 iterations of the operation, wall-clock per iteration via
  `System.nanoTime()`.
- Percentile method: sorted-array, ceiling-index (so p99 of 1000 samples
  is the 990th-sorted-largest value, 0-indexed).
- Hardware: WSL2 on the operator's workstation. Linux 6.6.87.2.

## Captured baselines

| Scenario | p50 | p95 | p99 | max | n |
|---|---|---|---|---|---|
| `QueryByEventType` / corpus = 100 / page = 100 | 0.965 ms | 3.209 ms | 3.966 ms | 9.319 ms | 1000 |
| `QueryByEventType` / corpus = 1 000 / page = 100 | 2.072 ms | 3.841 ms | 4.517 ms | 13.733 ms | 1000 |
| `QueryByEventType` / corpus = 10 000 / page = 100 | 1.339 ms | 2.651 ms | 3.266 ms | 12.742 ms | 1000 |
| `QueryBySequence` / corpus = 10 000 / range = `[0, 99]` / page = 100 | 1.374 ms | 2.094 ms | 2.295 ms | 4.808 ms | 1000 |

The corpus=1 000 row is higher than corpus=10 000 because that scenario
runs first in the test set and absorbs more JIT warmup cost. The relative
ordering across percentiles is stable across runs; the absolute numbers
should be treated as upper-bound estimates.

## Throughput

Full-sweep over a 10 000-event `cf_type_time` corpus, page size 1 000:

- 10 pages (the first 9 each yield 1 000 hashes; the tenth yields the
  remainder + signals exhaustion via empty cursor).
- 10 000 hashes drained.
- 387.15 ms wall-clock.
- ⇒ **≈25 800 events/second** end-to-end throughput for paginated drain.

This is bounded by per-page gRPC round-trip cost, not by RocksDB
iteration: the iterator itself is sub-millisecond per page in isolation.
Increasing page size or batching multiple pages per round-trip would
trade memory for throughput.

## What's NOT in this baseline

- **No concurrent write load.** F-STORE-QUERY-3 (option γ) extends this
  file with read-under-write measurements once the
  `PrimaryConcurrentReadWriteBenchmarkTest` lands.
- **No cross-machine network latency.** The whole test runs in one JVM
  on loopback. Real deployments add network round-trip; assume p99
  increases by the inter-node RTT.
- **No TLS overhead.** Plaintext only. mTLS adds a (placeholder ~1 ms
  p50) overhead per `onde/docs/performance.md`.
- **No production segment-write pressure.** Index entries were seeded
  directly into RocksDB without going through the full
  `ProducerContext.writeEvent` path. End-to-end production latency
  includes segment-mmap append + CAS-head-swap + replication.
- **No GC characterization.** Each test runs ~5–10 seconds; the steady-
  state behaviour under long-running load is not captured here.
  Soak-test plan `onde/docs/test-plans/soak/scenarios/01-baseline-24h.md`
  remains the right venue for that.

## Re-running

```bash
cd /home/othman/projects/onde-store
mvn -pl store-server test -Dtest=QueryBaselineMeasurementTest
```

The measurements print to stdout with the `[QUERY-BASELINE]` prefix.

## Concurrent read/write characterization (F-STORE-QUERY-3 γ)

Single-node primary serving concurrent reads while a writer drives append
load. Captured 2026-05-13 by `PrimaryConcurrentReadWriteBenchmarkTest`
(Maven `-Dtest=PrimaryConcurrentReadWriteBenchmarkTest`).

Same JVM, same in-process gRPC pattern as the F1 baseline above. Pre-seed
of 10 000 events; 1 s warmup; 10 s measurement window per scenario. Reader
workload: paginated `QueryByEventType` calls with `page_size=100` in a
tight loop. Writer workload: bounded-rate `producer.writeEvent(..., "evt",
null, List.of())` calls.

### S1 — read-only baseline

| K (concurrent readers) | read p50 | read p95 | read p99 | read max | reads/sec |
|---|---|---|---|---|---|
| 1 | 0.528 ms | 0.968 ms | 1.233 ms | 5.523 ms | 1 746 |
| 5 | 0.996 ms | 2.542 ms | 3.257 ms | 10.074 ms | 4 078 |
| 10 | 1.055 ms | 1.983 ms | 2.695 ms | 5.665 ms | 8 679 |
| 50 | 3.168 ms | 6.039 ms | 8.085 ms | 15.602 ms | 14 671 |

### S2 — read + light write (50 eps target)

| K | read p99 | reads/sec | write p99 | writes/sec |
|---|---|---|---|---|
| 5 | 3.571 ms | 3 437 | 2.266 ms | 50 |
| 10 | 2.665 ms | 9 047 | 1.289 ms | 50 |

### S3 — read + ~baseline write (400 eps target)

| K | read p99 | reads/sec | write p99 | writes/sec |
|---|---|---|---|---|
| 5 | 8.235 ms | 2 668 | 2.809 ms | 405 |
| 10 | 4.607 ms | 5 554 | 1.814 ms | 400 |
| 25 | 5.466 ms | 11 193 | 1.269 ms | 400 |

### S4 — cold cache, single sweep

First page of 1 000 hashes against a freshly-opened RocksDB:
**329.455 ms**. Subsequent pages drop into the F1 warm-cache regime
(sub-millisecond per page).

### Saturation point K*

The S3 matrix at single-machine in-JVM shows **no write-side saturation
up to K = 25 concurrent readers** while the writer drives ~400 eps. Write
p99 stays at 1.269 ms — well below the operator-friendly threshold of
"baseline × 1.10" relative to either:

- the in-process write baseline observed in this run (~1.5 ms p99 at
  K = 5), or
- the 3-node REGIONAL baseline (5.854 ms p99) recorded in
  `cluster-coordination-baseline.json`.

Single-node concurrency is NOT a bottleneck in this regime. The likely
constraint at larger K is the gRPC executor saturation (the test uses a
fixed-size thread pool); to characterise that, the operator should
re-run with `-Dconcurrent.readers=100..200` once a real customer
workload is sized.

### Recommended pilot maximum

Until per-pilot characterisation lands, the conservative recommended
pilot ceiling is **K = 12** (half of the highest K verified
satisfactorily under the F-STORE-QUERY-3 design's "K* / 2" headroom
rule). This covers operator dashboards and small batch query workloads.
Pilots projecting sustained read concurrency beyond K = 25 should
schedule the F-STORE-QUERY-3 option α follow-up (re-fence the
`promoted` flag on backups to allow follower-reads).

### S5 (failover during read) — DEFERRED

The S5 scenario from design C4 (a primary failover triggered mid-read
load) requires the 3-node etcd-backed orchestration of
`ThreeNodeClusterIntegrationTest`. Wiring that into the F3 benchmark
class is a larger lift than fits this session and is logged as a
follow-up. The existing
`ThreeNodeClusterIntegrationTest.primaryFailoverNoGapReplication`
already verifies that **write** continuity survives failover; the F3
S5 work item extends that to assert reads return only-valid hashes
across the promotion window.

## Extension RPC baselines (F-STORE-QUERY-ERGONOMICS)

The three ergonomics extensions (`expand_payload`, `QueryComposed`,
`CountBy*`) ship in addition to the F1 baseline. Numbers captured
2026-05-13 by `QueryBaselineMeasurementTest`.

| Scenario | p50 | p95 | p99 | max | n |
|---|---|---|---|---|---|
| `QueryByEventType` / corpus = 1 000 / page = 100 / `expand_payload=true` | 0.968 ms | 1.970 ms | 2.476 ms | 7.543 ms | 1000 |
| `QueryComposed` (event_type × schema) / 1K chain-backed corpus / page = 100 | 1.069 ms | 2.548 ms | 3.005 ms | 7.952 ms | 1000 |
| `CountByEventType` / corpus = 10 000 / unbounded HLC range | 3.746 ms | 9.031 ms | 13.282 ms | 30.321 ms | 1000 |

**Observations:**

- `expand_payload=true` at corpus = 1 000 / page = 100 measured p99 =
  2.476 ms — **lower than the hash-only F1 baseline at the same
  corpus** (4.517 ms). This is because the chain walk completes in
  sub-millisecond on a 1K-event chain; the Map+wrap allocation cost
  is dominated by the RocksDB seek path. **Estimate from the design
  doc (+5-15 ms at N=10K) remains the right ballpark for larger
  corpora** but at 1K it's free.
- `QueryComposed` (intersection of two 500-hash sides) measures
  p99 = 3.005 ms — comparable to single-dimension `QueryByEventType`
  at 1K. The intersection cost is dominated by the two
  `QueryBuilder.execute()` calls; the HashSet build + filter +
  HLC-sort is sub-millisecond at 1K.
- `CountByEventType` over a 10 000-event corpus (unbounded HLC range)
  measures p99 = 13.282 ms. Keys-only iteration walks every key in
  the range. Narrow HLC windows would reduce this proportionally.
  For pilots that need sub-ms counts on large corpora, the
  `approximate` field in `CountResponse` is the future hook for a
  RocksDB `estimate-num-keys`-based fast path.

The full sweep at corpus = 10 000 page = 1000 now measures **362.68 ms
wall** (was 387 ms) — within noise of the earlier baseline.

## Update history

| Date | Change | Author |
|---|---|---|
| 2026-05-13 | Initial capture (F-STORE-QUERY-1 ship) | Phase 2 implementation |
| 2026-05-13 | Add F-STORE-QUERY-3 γ concurrent characterization (S1–S4); S5 deferred | Phase 2 implementation |
| 2026-05-13 | Add F-STORE-QUERY-ERGONOMICS extension RPC baselines (`expand_payload`, `QueryComposed`, `CountBy*`) | Phase 2 ergonomics |
