# Onde Store Metrics

All metrics use [Micrometer](https://micrometer.io) and are exposed at
`http://<node>:9090/metrics` in Prometheus format. The `.` separators in registration names
(e.g. `onde.replication.phi`) are translated to `_` by the Prometheus naming convention
(`onde_replication_phi`). All examples below use the on-the-wire Prometheus form.

> **MVP scope notice.** The metrics catalog below reflects the **actual** metrics emitted
> by `0.1.0-SNAPSHOT` of `io.onde:store-server` (audited from source 2026-05-08). The 08.04
> prompt anticipated additional metrics (`onde_store_writes_per_second`,
> `onde_store_signing_duration_seconds`, etc.) that are **not** implemented today; those are
> listed in [Anticipated but not yet implemented](#anticipated-but-not-yet-implemented) so
> ops dashboards don't reference fields that produce no data.
>
> The implemented set is sufficient for production observability of cluster health,
> replication, and disk; performance histograms (write/read latency) are deferred to a
> follow-up release, captured in the morning-review findings.

## Tag conventions

| Tag         | Source                                         | Meaning |
|-------------|------------------------------------------------|---------|
| `node_id`   | per-node config `cluster.node_id`              | Unique identifier of the emitting node — every cluster-scoped metric carries this |
| `instance`  | Prometheus scrape-target instance              | The `<host>:<port>` Prometheus scraped from |

## Cluster health

### `onde_cluster_active_set_size`
- **Type**: Gauge
- **Tags**: `node_id`
- **What**: Size of the cluster's active replication set as observed by this node.
- **Expected**: 3 in steady state (the leader plus 2 backups). Drops to 2 transiently
  during fencing; sustained < 3 indicates a degraded cluster.

### `onde_cluster_active_backup_count`
- **Type**: Gauge
- **Tags**: `node_id`
- **What**: Number of backups the leader sees as actively replicating.
- **Expected**: 2 in steady state on the leader; 0 on follower nodes.

### `onde_cluster_healthy_backup_count`
- **Type**: Gauge
- **Tags**: `node_id`
- **What**: Number of backups passing health checks (phi-accrual under threshold,
  replication current).
- **Expected**: 2 in steady state.

### `onde_cluster_minimum_replicas`
- **Type**: Gauge
- **Tags**: `node_id`
- **What**: Configured minimum quorum size for write acks (`cluster.replication.min_replicas_for_ack`).
- **Use**: divide `onde_cluster_healthy_backup_count` + 1 (for the leader) by this to get
  a "headroom" view.

### `onde_cluster_active_set_generation`
- **Type**: Gauge
- **Tags**: `node_id`
- **What**: Monotonically-increasing fence/generation token bumped on every active-set
  change.
- **Use**: alert on `delta(...[5m]) > 5` to catch flapping membership.

### `onde_cluster_fenced_nodes_count`
- **Type**: Gauge
- **Tags**: `node_id`
- **What**: Number of nodes currently fenced out of the active set.
- **Expected**: 0 in steady state.

### `onde_cluster_replication_streams`
- **Type**: Gauge
- **Tags**: `node_id`
- **What**: Open replication-stream count. On the leader, equals the number of healthy
  backups receiving updates.

### `onde_node_health_mode`
- **Type**: Gauge
- **Tags**: `node_id`
- **What**: Numeric encoding of the node's `NodeHealthState` mode. Values: `0` healthy,
  `1` degraded, `2` failed (consult source for the canonical mapping).

## Replication

### `onde_replication_state`
- **Type**: Gauge
- **Tags**: `node_id`
- **What**: Numeric encoding of the replication-manager state machine. Map values via the
  `MultiBackupReplicationManager.State` enum in source.

### `onde_replication_phi`
- **Type**: Gauge
- **Tags**: `node_id`, `peer_node_id`
- **What**: Phi-accrual failure-detector value for each peer. Higher = more suspicious.
- **Expected**: < 5 in steady state (the threshold default is 8).
- **Alert**: > 8 sustained for 30s ≈ peer is failing.

### `onde_replication_in_flight_count`
- **Type**: Gauge
- **Tags**: `node_id`
- **What**: Number of in-flight replication ack waits. Spikes during write bursts and
  drops back to near zero in steady state.

### `onde_replication_degraded_pending`
- **Type**: Gauge
- **Tags**: `node_id`
- **What**: Pending writes when the cluster is operating below quorum (degraded mode).
- **Alert**: > 0 sustained ≈ writes are queuing rather than acking.

### `onde_replication_client_closed_count`
- **Type**: Counter
- **Tags**: `node_id`
- **What**: Total replication-client connections closed (graceful + abrupt).

### `onde_replication_hash_mismatch_count`
- **Type**: Counter
- **Tags**: `node_id`
- **What**: Times a replication batch was rejected because the leader's hash didn't match
  the follower's expected predecessor.
- **Alert**: rate > 0 sustained ≈ chain divergence; engage incident response immediately.

## Disk

### `onde_disk_usage_ratio`
- **Type**: Gauge
- **Tags**: `node_id`
- **What**: `used / capacity` for the data dir, in `[0, 1]`.
- **Alert**: > 0.8 for 10 min (`warning`); > 0.99 for 1 min (`critical`).

### `onde_disk_status`
- **Type**: Gauge
- **Tags**: `node_id`
- **What**: Numeric `DiskSpaceGuard.Status` — `0` OK, `1` WARNING (over `disk.warning_threshold`),
  `2` HARD_LIMIT (writes refused).

### `onde_disk_free_bytes`
- **Type**: Gauge
- **Tags**: `node_id`

## Read cache

### `onde_read_cache_hit_rate`
- **Type**: Gauge
- **Tags**: `node_id`
- **What**: Read-cache hit ratio in `[0, 1]`.
- **Expected**: > 0.9 for read-heavy workloads with hot data; lower is fine for
  write-heavy workloads.

### `onde_read_cache_size_bytes`
- **Type**: Gauge
- **Tags**: `node_id`

## Coordination (etcd)

### `onde_coordination_etcd_reachable`
- **Type**: Gauge
- **Tags**: `node_id`
- **What**: `1` if etcd is reachable, `0` if not.
- **Alert**: `0` for any duration on a leader is critical.

### `onde_coordination_etcd_last_success_age_seconds`
- **Type**: Gauge
- **Tags**: `node_id`
- **What**: Seconds since the last successful etcd RPC.
- **Alert**: > 60s sustained ≈ etcd flapping.

### `onde_coordination_promoter_etcd_unavailable_retries`
- **Type**: Counter
- **Tags**: `node_id`

### `onde_coordination_promoter_chain_promotion_refused`
- **Type**: Counter
- **Tags**: `node_id`
- **What**: Promotions blocked because the predecessor chain pin didn't match.
- **Alert**: > 0 ≈ failed leader promotion attempt; investigate.

## Producer / data path

### `onde_producer_shards_count`
- **Type**: Gauge
- **Tags**: `node_id`
- **What**: Number of producer shards currently mounted on this node.

### `onde_metadata_active_set_write_success`
- **Type**: Counter
- **Tags**: `node_id`

### `onde_metadata_active_set_write_failure`
- **Type**: Counter
- **Tags**: `node_id`
- **Alert**: rate > 0 sustained ≈ etcd write path failing for membership updates.

### `onde_metadata_active_set_gap_count`
- **Type**: Counter
- **Tags**: `node_id`
- **What**: Times a node observed a generation-token gap in the active-set sequence
  (indicates membership update lost in transit).

## Hybrid logical clock

### `onde_hlc_physical_skew_nanos`
- **Type**: Gauge
- **Tags**: `node_id`
- **What**: Last observed nanosecond difference between this node's wall clock and the
  HLC's logical advance. Sustained > 1 second ≈ NTP / chrony broken on this host.

### `onde_hlc_backward_jump_count`
- **Type**: Counter
- **Tags**: `node_id`
- **What**: Times the wall clock jumped backwards. Should be 0 in production with NTP.

## JVM and process

Standard JVM metrics auto-exposed by Micrometer's JVM binders: `jvm_memory_used_bytes`,
`jvm_gc_pause_seconds`, `jvm_threads_states`, `process_cpu_usage`, etc. See
[Micrometer JVM metrics](https://docs.micrometer.io/micrometer/reference/reference/jvm.html)
for the full list. They follow Prometheus naming conventions and need no per-metric
documentation here.

## Anticipated but not yet implemented

The 08.04 prompt anticipated the following metrics. They are **not** emitted by
`0.1.0-SNAPSHOT` and should not be referenced from dashboards or alerts until they land.
Captured here so morning review can prioritise:

| Anticipated name                          | Status | Notes |
|-------------------------------------------|--------|-------|
| `onde_store_replication_lag_events`       | NOT IMPLEMENTED | Use `onde_replication_in_flight_count` + `onde_replication_phi` as proxy until implemented |
| `onde_store_replication_lag_seconds`      | NOT IMPLEMENTED | Same |
| `onde_store_replication_writes_acknowledged_total` | NOT IMPLEMENTED | |
| `onde_store_replication_writes_failed_total` | NOT IMPLEMENTED | Use `onde_metadata_active_set_write_failure` (different concept but related) |
| `onde_store_segments_active`              | NOT IMPLEMENTED | |
| `onde_store_segments_closed_total`        | NOT IMPLEMENTED | |
| `onde_store_rocksdb_compaction_pending_bytes` | NOT IMPLEMENTED | RocksDB exposes this internally; would need explicit Micrometer registration to surface |
| `onde_store_rocksdb_block_cache_hit_ratio` | NOT IMPLEMENTED | RocksDB exposes this internally; would need explicit Micrometer registration |
| `onde_store_writes_per_second`            | NOT IMPLEMENTED | A `rate(onde_store_replication_writes_acknowledged_total[5m])` derivation works once the counter exists |
| `onde_store_reads_per_second`             | NOT IMPLEMENTED | |
| `onde_store_write_duration_seconds`       | NOT IMPLEMENTED | Histogram for end-to-end write latency including replication ack |
| `onde_store_signing_duration_seconds`     | NOT IMPLEMENTED | Histogram for ECDSA signing duration per write |
| `onde_store_errors_total`                 | NOT IMPLEMENTED | Categorised error counter |

The implemented metrics are sufficient for production observability today (cluster health,
replication, disk, etcd, HLC). The anticipated gap covers performance histograms and
high-level rate counters; first customer engagement that wants per-percentile latency SLOs
will trigger their implementation.

## See also

- [`grafana-dashboard.json`](grafana-dashboard.json) — reference Grafana dashboard
- [`alerts.yaml`](alerts.yaml) — Prometheus alerting rules
- [`logging.md`](logging.md) — log format and key events to monitor
- [`docs/operations.md`](../operations.md) — incident-response procedures referenced from
  alerts
