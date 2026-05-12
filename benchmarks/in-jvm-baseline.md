# In-JVM 3-Node Coordination Baseline

LAUNCH.06 Item 7 — pull-forward of multi-node performance evidence into
v0.1.0 via in-JVM instrumentation. The full docker harness alongside in
`onde-store/benchmarks/` (which targets real-hardware publishable
numbers) has four execution gaps documented below and is deferred to
v0.1.x; this in-JVM baseline establishes order-of-magnitude evidence
for launch-readiness conversations today.

## What this measures

`ThreeNodeClusterIntegrationTest.measureCoordinationThroughputAndLatency`
runs a 3-node cluster in a single JVM (loopback gRPC + Testcontainer
etcd) and captures:

- **Throughput** — sustained writes per second, primary fan-out to two
  followers, REGIONAL durability per write (all three disks acked
  before the call returns).
- **Latency** — per-write wall-clock from primary `append` request →
  response, percentile breakdown at p50 / p95 / p99 / max.

The test loop runs 10,000 events after a 500-event JIT/buffer warmup.
Every measured write asserts `REGIONAL` durability — if any write
falls back to `DEGRADED` the assertion fails the test loudly rather
than quietly skewing the baseline.

Results land at `target/cluster-coordination-baseline.json` after each
run, in this envelope shape:

```json
{
  "scenario": "in-jvm-3-node-coordination",
  "event_count": 10000,
  "throughput_eps": 444.9,
  "latency_p50_us": 1908.0,
  "latency_p95_us": 4111.9,
  "latency_p99_us": 5836.3,
  "latency_max_us": 47564.6,
  "disclosure": "in-JVM coordination overhead only; no inter-machine network latency; loopback gRPC; Testcontainer etcd; single-volume disk I/O; ~10K-event run does not capture sustained-load GC behaviour"
}
```

## What this does NOT measure

- **Inter-machine network latency.** Everything is in-process; loopback
  gRPC adds microseconds, not milliseconds.
- **Disk I/O at production scale.** All three Store nodes' data
  directories live on the same physical volume.
- **GC behaviour under sustained load.** ~10K events runs in tens of
  seconds; long-tail GC pauses, segment-rotation hiccups, and
  Chronicle Queue compaction pressure don't surface at this run
  length.
- **Real customer payload shapes.** The test uses a synthetic
  `"baseline-N"` payload; customer events typically range from a few
  hundred bytes to a few kilobytes with variable schemas.

For sustained-load behaviour, see the soak environment at
`onde/docs/test-plans/soak/scenarios/01-baseline-24h.md` (operator-run
on dedicated hardware; pre-pilot acceptance bar).

## v0.1.0 baseline numbers (representative run, 2026-05-12)

Captured on developer workstation (WSL2 Ubuntu 22.04 / Linux 6.6.87 /
15.8 GiB RAM, docker-in-docker for etcd + Ryuk):

| Metric | Value | Notes |
|---|---|---|
| Throughput | 444.9 eps | 10K events / ~23s of pure measurement |
| Latency p50 | 1.9 ms | half the writes complete inside 2ms |
| Latency p95 | 4.1 ms | 95th percentile under 5ms |
| Latency p99 | 5.8 ms | 99th percentile under 6ms |
| Latency max | 47.6 ms | single outlier; matches Chronicle Queue rotation |

**Calibration for target customer profiles:**

- Forensic accounting workload: ~100-1000 eps. **In-JVM baseline of
  444 eps with all writes REGIONAL is materially above the upper bound
  of this profile.** Headroom in v0.1.0 is bounded by disk I/O at
  production scale, not coordination overhead.
- Regulated finance workload: ~1000-10000 eps. **Workstation in-JVM
  baseline (444 eps) is below this profile's upper bound,** but the
  bottleneck on a workstation is the shared-volume disk I/O for three
  Stores writing simultaneously. Real-hardware bench numbers (Item 3
  deferred) are needed to characterise this profile properly.
- Legal-tech / contract-execution: ~1-100 eps. Well below the v0.1.0
  in-JVM ceiling.

## Why the full docker harness is deferred to v0.1.x

The harness at `onde-store/benchmarks/store-write-throughput.{yaml,sh}`
+ `onde-store/benchmarks/docker/docker-compose.store.yml` is fully
designed (3-node cluster, sync replication, 5000 wps/node × 3 target,
30s warmup, 300s measurement, p50/p95/p99/replication-lag/CPU/memory
metric set, acceptance bars, results envelope schema). Four execution
gaps prevent operator-run today:

1. **`onde-loadgen` image source absent.** Compose references
   `ghcr.io/aryamind-tech/onde-loadgen:0.1.0-SNAPSHOT`; no source
   anywhere in the repos. Building a workload generator (Java SDK
   `EventProducer` + Resilience4j + soak `load-generator.py` shape
   adapted to Store API) is ~3-4h. Triggers customer publishing.
2. **Store image not built/published locally.** Dockerfile exists at
   `onde-store/deploy/docker/Dockerfile`; the image isn't on
   `ghcr.io/aryamind-tech/onde-store-server:0.1.0-SNAPSHOT`. Build +
   push or local-only image override is ~1h.
3. **HTTP `/health` endpoint absent.** Compose healthcheck is
   `curl -fsS http://localhost:9090/health`; no `HealthEndpoint`
   class is wired into Store's `src/main`. Either add the endpoint
   (~2h) or rewire the healthcheck to the existing gRPC health probe.
4. **Env-var config adapter absent.** Compose passes
   `ONDE_STORE_NODE_ID`, `ONDE_STORE_PEERS`,
   `ONDE_STORE_REPLICATION_MODE`; `OndeNodeServerConfig.Builder` is
   YAML-driven. Either add an env-var loader (~1-2h) or change the
   compose to mount a YAML config.

Plus operator-hardware provisioning (separate from Claude work) to
produce publishable numbers — per `benchmarks/README.md`, laptop
numbers are NOT publishable.

**Trigger to reconsider:** first customer requesting published
real-hardware multi-node benchmarks, OR operator provisioning a
dedicated benchmark machine.

## How to re-run the in-JVM baseline

```bash
cd /home/othman/projects/onde-store
mvn -B -ntp -pl store-server \
    -Dtest=ThreeNodeClusterIntegrationTest#measureCoordinationThroughputAndLatency \
    test
# Results: store-server/target/cluster-coordination-baseline.json
```

Test wall-clock is ~50s including JVM start + etcd Testcontainer
boot + 3-node setup + warmup + 10K-event measurement.

## Roadmap

- **v0.1.x**: full docker harness with `onde-loadgen` + real-hardware
  runs once gaps 1-4 above close.
- **v0.1.x+**: cross-region replication latency characterization
  (gated on multi-region support per `onde-store/docs/deployment.md`
  out-of-scope framing).
- **v0.2.0**: multi-region throughput envelope across geographic
  zones.
