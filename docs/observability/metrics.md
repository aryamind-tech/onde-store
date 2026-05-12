# Onde Store Metrics

> **v0.1.0 reality check.** Onde Store does NOT ship a Prometheus HTTP scrape
> endpoint. Metrics live in an in-process [Micrometer](https://micrometer.io)
> `SimpleMeterRegistry` reachable via `OndeNodeServer.meterRegistry()` /
> `BackupNodeServer.meterRegistry()`. Operators wanting Prometheus / Datadog
> / OTLP scrape are expected to wire an exporter themselves — see
> [Wiring an external scrape endpoint](#wiring-an-external-scrape-endpoint).
> The metric names below are the **Micrometer** names (dotted form). When you
> wire a Prometheus exporter, Micrometer's
> [`PrometheusMeterRegistry`](https://docs.micrometer.io/micrometer/reference/implementations/prometheus.html)
> translates the dots to underscores: `onde.disk.usage_ratio` →
> `onde_disk_usage_ratio`. Both forms are listed in each section.
>
> This document was audited against `0.1.0-SNAPSHOT` of `io.onde:store-server`
> on 2026-05-09 against the actual `meterRegistry()` returned by
> `OndeNodeServer` and `BackupNodeServer`.

## Metric counts at v0.1.0

| Surface                                              | Counters | Gauges | Timers |
|------------------------------------------------------|---------:|-------:|-------:|
| `OndeNodeServer.meterRegistry()` (primary, default wiring) | 0       | 3     | 0     |
| `BackupNodeServer.meterRegistry()` (backup, default wiring) | 0       | 7     | 0     |
| Available via opt-in `registerMetrics(...)` helpers       | 2       | ~22   | 0     |

There are **no histograms or timers** at v0.1.0. The 08.04 prompt anticipated
write-latency histograms; those land in a follow-up release. For latency SLOs
today, measure from the SDK side.

## Tag conventions

| Tag             | Source                                   | Where used |
|-----------------|------------------------------------------|------------|
| `node_id`       | `OndeNodeServerConfig.nodeId()`          | every cluster-scoped metric |
| `producer_id`   | `OndeNodeServerConfig.producerId()`      | replication, read-cache, shard, active-set metadata |
| `shard_id`      | `OndeNodeServerConfig.shardId()`         | replication-stream client |
| `backup_node_id`| Peer node id                             | per-peer replication metrics |
| `peer_node_id`  | Peer node id                             | phi-accrual (when wired by operator) |

When a Prometheus exporter is wired, the Prometheus `instance` label is added
by the scraper itself.

---

## Wiring an external scrape endpoint

At v0.1.0 the runtime exposes **no** built-in HTTP `/metrics` listener. The
following operator paths are supported:

### Option A — Add a Micrometer Prometheus exporter (recommended)

The `meterRegistry()` accessor returns the live `MeterRegistry`. Operators
embedding the server can attach a
[`PrometheusMeterRegistry`](https://docs.micrometer.io/micrometer/reference/implementations/prometheus.html)
alongside the bundled `SimpleMeterRegistry` and stand up a small HTTP listener
(e.g. via `com.sun.net.httpserver.HttpServer`) on a dedicated port. Sketch:

```java
PrometheusMeterRegistry prom = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
((CompositeMeterRegistry) server.meterRegistry()).add(prom);  // requires wrapping at start
HttpServer http = HttpServer.create(new InetSocketAddress(9090), 0);
http.createContext("/metrics", exchange -> {
    String body = prom.scrape();
    exchange.sendResponseHeaders(200, body.length());
    exchange.getResponseBody().write(body.getBytes());
    exchange.close();
});
http.start();
```

The wrapping step (replacing the bundled `SimpleMeterRegistry` with a
`CompositeMeterRegistry`) requires a small patch to `OndeNodeServer.start()`
or a customer-side fork of the entry point. Engagement support is available
from `support@onde.io`.

### Option B — JMX / `jcmd`

The `SimpleMeterRegistry` can be inspected via JMX once a `JmxMeterRegistry`
is wired (same wrapping pattern as Option A). For ad-hoc reads without code
changes, `jcmd <pid> GC.heap_info` and `jcmd <pid> Thread.print` confirm the
process is alive but do NOT enumerate the meter registry's contents — only an
explicit exporter does.

### Option C — Push from a sidecar

A sidecar container that links against `store-server` as a library and reads
`OndeNodeServer.meterRegistry()` over a small admin JNI / gRPC layer is a
viable customer-engagement path; we do not ship one at v0.1.0.

---

## Auto-wired metrics (default `OndeNodeServer.meterRegistry()`)

The following metrics are registered into `OndeNodeServer.meterRegistry()`
unconditionally on every primary-node startup. Their Prometheus form is the
dotted name with `.` → `_`.

### `onde.hlc.physical_skew_nanos`
- **Type**: Gauge
- **Tags**: `node_id`
- **What**: Most recent `(HLC physical millis − wall millis) × 1e6`.
- **Use**: persistently large positive values mean wall-clock is drifting
  slow against the HLC. Sustained `> 1e9` (1 second) ≈ NTP / chrony broken
  on this host.

### `onde.hlc.backward_jump_count`
- **Type**: Gauge over `AtomicLong` counter
- **Tags**: `node_id`
- **What**: Wall-clock backward jumps observed by the HLC. Each NTP step
  correction or VM live-migration that lands in the past increments by 1.
- **Use**: should be 0 in production with NTP. Non-zero ≈ investigate
  clock-skew sources.

### `onde.metadata.active_set.gap_count`
- **Type**: Gauge over `int` field
- **Tags**: `node_id`
- **What**: Number of events scanned at startup (up to `STARTUP_AUDIT_MAX_EVENTS`)
  that lacked active-set metadata.
- **Use**: non-zero indicates a provenance gap — verifier will flag those
  events; raise an incident.

---

## Auto-wired metrics (default `BackupNodeServer.meterRegistry()`)

Backup nodes wire a richer default set because their lifecycle is simpler.

### `onde.disk.usage_ratio`
- **Type**: Gauge
- **Tags**: `node_id`
- **What**: Data-directory disk usage ratio in `[0, 1]`.
- **Alert**: `> 0.8` for 10 min (warning); `> 0.99` for 1 min (critical).

### `onde.disk.status`
- **Type**: Gauge
- **Tags**: `node_id`
- **What**: `DiskSpaceGuard.Status` — `0` OK, `1` WARNING (over the configured
  warn threshold), `2` BLOCKED (writes refused).

### `onde.disk.free_bytes`
- **Type**: Gauge
- **Tags**: `node_id`
- **What**: Free bytes available on the data-directory `FileStore`.

### `onde.node.health_mode`
- **Type**: Gauge
- **Tags**: `node_id`
- **What**: `0` OPERATIONAL, `1` READ_ONLY, `2` FAILED. Driven by
  `NodeHealthState` — flips to READ_ONLY on chain corruption, FAILED on
  unrecoverable startup.

### `onde.replication.hash_mismatch.count`
- **Type**: Gauge over `AtomicLong` counter (incremented in
  `BackupNodeServiceImpl`)
- **Tags**: `node_id`
- **What**: Events received via replication whose wire-stamped hash did not
  match the recomputed preimage hash.
- **Alert**: `> 0` ever. Network corruption or malicious producer suspected.

### `onde.hlc.physical_skew_nanos`, `onde.hlc.backward_jump_count`
Same definition as on the primary. Backups register the same HLC pair via the
shared `BackupNodeServer.registerHlcMetrics(...)` helper.

---

## Opt-in metrics — registered when an operator calls `registerMetrics(...)`

The remaining metrics are emitted by classes that expose a public
`registerMetrics(MeterRegistry, ...)` method but are NOT called from the
default wiring at v0.1.0. Customer integrations that wire them get a richer
observability surface; alerts and dashboards reference these on the
assumption that the operator has wired them. If you have not, those queries
will return no data.

### Cluster (`ClusterMetrics.register(...)`, `ClusterMetrics.registerActiveSetGauges(...)`)

| Name                                     | Type  | Tags        | What |
|------------------------------------------|-------|-------------|------|
| `onde.cluster.healthy_backup_count`      | Gauge | `node_id`   | Backups in HEALTHY replication state. |
| `onde.cluster.active_backup_count`       | Gauge | `node_id`   | Total backups in the fan-out (any state). |
| `onde.cluster.replication_streams`       | Gauge | `node_id`   | Open primary→backup replication streams. |
| `onde.cluster.active_set_generation`     | Gauge | `node_id`   | Monotonic counter; increments on every active-set reconfig. |
| `onde.cluster.active_set_size`           | Gauge | `node_id`   | Total nodes in the active set. Sustained `<` `minimum_replicas` ≈ degraded. |
| `onde.cluster.minimum_replicas`          | Gauge | `node_id`   | Configured minimum-replicas floor. |
| `onde.cluster.fenced_nodes_count`        | Gauge | `node_id`   | Nodes locally observed to be FENCED. |

### Replication (`ReplicationMetrics.register(...)`, per-peer `registerMetrics(...)`)

| Name                                     | Type    | Tags                                                | What |
|------------------------------------------|---------|-----------------------------------------------------|------|
| `onde.replication.phi`                   | Gauge   | `node_id`                                           | Phi-accrual suspicion value for the primary's view of its backup. |
| `onde.replication.degraded.pending`      | Gauge   | `node_id`                                           | Events written during DEGRADED that have not yet been replayed. |
| `onde.replication.state`                 | Gauge   | `node_id`                                           | `0` HEALTHY, `1` DEGRADED, `2` WRITE_BLOCKED. |
| `onde.replication.in_flight_count`       | Gauge   | `producer_id`, `shard_id`, `backup_node_id`         | Events sent to this backup but not yet acked. |
| `onde.replication.client.closed.count`   | Gauge   | `backup_node_id`                                    | Times the GracePeriodManager closed an orphaned ReplicationStreamClient. |

### Coordination (`EtcdCoordinator.registerMetrics(...)`, `BackupPromoter.registerMetrics(...)`)

| Name                                                  | Type    | Tags                       | What |
|-------------------------------------------------------|---------|----------------------------|------|
| `onde.coordination.etcd.reachable`                    | Gauge   | `node_id`                  | `1` if last etcd RPC succeeded; `0` otherwise. |
| `onde.coordination.etcd.last_success_age_seconds`     | Gauge   | `node_id`                  | Seconds since the last successful etcd RPC. |
| `onde.coordination.promoter.etcd_unavailable_retries` | Gauge   | `node_id`, `producer_id`   | Poll ticks where the BackupPromoter could not reach etcd. |
| `onde.coordination.promoter.chain_promotion_refused`  | Gauge   | `node_id`, `producer_id`   | Poll ticks where the promoter saw a primary record that no longer matched its expectedPredecessor and stood down. |

### Read cache (`ReadCache.registerMetrics(...)`)

| Name                            | Type  | Tags                       | What |
|---------------------------------|-------|----------------------------|------|
| `onde.read_cache.hit_rate`      | Gauge | `node_id`, `producer_id`   | Hit rate for closed-segment reads in `[0, 1]`. |
| `onde.read_cache.size_bytes`    | Gauge | `node_id`, `producer_id`   | Bytes currently held in the cache. |

### Sharding (`ShardManager.registerMetrics(...)`)

| Name                          | Type  | Tags          | What |
|-------------------------------|-------|---------------|------|
| `onde.producer.shards_count`  | Gauge | `producer`    | Current internal shard count for the producer. |

### Active-set metadata (`MultiBackupReplicationManager` constructor — uses its own internal registry by default)

These are the only true `Counter`s in the codebase; they live on the registry
passed to `MultiBackupReplicationManager.Builder.meterRegistry(...)`. The
default production wiring does NOT pass `OndeNodeServer.meterRegistry()`
through to the MBRM, so by default these counters are isolated. To surface
them, operators must construct the MBRM with an explicit registry handle.

| Name                                       | Type    | Tags          | What |
|--------------------------------------------|---------|---------------|------|
| `onde.metadata.active_set.write.success`   | Counter | `producer_id` | Successful active-set metadata writes per event. |
| `onde.metadata.active_set.write.failure`   | Counter | `producer_id` | Failed active-set metadata writes per event — provenance gap. |

---

## JVM / process metrics

**LAUNCH.07 Gap 11.1 — bound by default at v0.1.0.** Both
`OndeNodeServer.start()` and `BackupNodeServer.start()` bind
Micrometer's standard JVM + system binders into the bundled
`SimpleMeterRegistry`:

- `JvmMemoryMetrics` — heap + non-heap usage by area
- `JvmGcMetrics` — pause counts, allocation rate, promotion
- `JvmThreadMetrics` — daemon / non-daemon / peak / live counts
- `ClassLoaderMetrics` — loaded / unloaded class counts
- `ProcessorMetrics` — CPU usage (process + system) + load average
- `UptimeMetrics` — JVM start time + uptime

When the operator wires a Prometheus exporter (Option A above),
these metrics surface under the standard `jvm_*` / `process_*` /
`system_*` names that every Java service is expected to expose.
No additional code change is needed during exporter wiring — the
binders are already attached to the registry the exporter scrapes.

---

## Anticipated metrics — NOT implemented at v0.1.0

The 08.04 prompt assumed a richer instrumentation surface. The following
names are **not** emitted at v0.1.0; do not reference them from dashboards
or alerts. Captured for roadmap visibility:

| Anticipated name                              | Status | Workaround |
|-----------------------------------------------|--------|------------|
| `onde_store_replication_lag_events`           | NOT IMPLEMENTED | Use `onde.replication.in_flight_count` + `onde.replication.phi` as proxy. |
| `onde_store_replication_lag_seconds`          | NOT IMPLEMENTED | Same. |
| `onde_store_replication_writes_acknowledged_total` | NOT IMPLEMENTED | The `MultiBackupReplicationManager.Builder` accepts an external registry — wire it to surface ack/failure counters. |
| `onde_store_replication_writes_failed_total`  | NOT IMPLEMENTED | Use `onde.metadata.active_set.write.failure` (related but distinct concept). |
| `onde_store_segments_active`                  | NOT IMPLEMENTED | Read the segment dir count from the filesystem if needed. |
| `onde_store_segments_closed_total`            | NOT IMPLEMENTED | |
| `onde_store_rocksdb_compaction_pending_bytes` | NOT IMPLEMENTED | RocksDB exposes this internally; explicit Micrometer binding required to surface. |
| `onde_store_rocksdb_block_cache_hit_ratio`    | NOT IMPLEMENTED | Same. |
| `onde_store_writes_per_second`                | NOT IMPLEMENTED | Derive from a wired `onde.metadata.active_set.write.success` counter via PromQL `rate(...)` once exporter is wired. |
| `onde_store_reads_per_second`                 | NOT IMPLEMENTED | |
| `onde_store_write_duration_seconds`           | NOT IMPLEMENTED | No write-latency histogram at v0.1.0. Measure from the SDK. |
| `onde_store_signing_duration_seconds`         | NOT IMPLEMENTED | |
| `onde_store_errors_total`                     | NOT IMPLEMENTED | Categorised error counter. Use log-aggregation alerting (see [`logging.md`](logging.md)) until then. |
| `onde_store_anchor.*` (TSA emit / verify)     | NOT IMPLEMENTED | The 09.07.1.2 / F-19 anchor work logs via SLF4J; Micrometer instrumentation is a planned follow-up. Watch logs from `io.onde.store.anchor.StoreTimeAnchorScheduler` and `DefaultStoreAnchorEmitter`. |
| `onde_store_resilience.*` (09.05 / 09.07.6)   | NOT IMPLEMENTED | Subsumed under `onde.replication.degraded.pending`, `onde.replication.state`, and `onde.coordination.promoter.*` for now. |

The implemented set is sufficient for production observability of cluster
health, replication, disk, etcd, and HLC. The anticipated gap covers
performance histograms, high-level rate counters, and per-subsystem error
catalogues; the first customer engagement that demands per-percentile
latency SLOs will trigger their implementation.

---

## See also

- [`grafana-dashboard.json`](grafana-dashboard.json) — reference Grafana dashboard.
- [`alerts.yaml`](alerts.yaml) — Prometheus alerting rules.
- [`logging.md`](logging.md) — log format and key events to monitor.
- [`../operations.md`](../operations.md) — incident-response procedures
  referenced from each alert.
- [`../deployment.md`](../deployment.md) — initial cluster deployment.
