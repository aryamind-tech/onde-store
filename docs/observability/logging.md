# Onde Store Logging

## Format

All logs are emitted as JSON to stdout (configurable in `store.yaml` via
`observability.logging`). Standard fields:

```json
{
  "@timestamp": "2026-05-04T10:30:00.000Z",
  "level": "INFO",
  "logger": "io.onde.store.replication.SyncReplicator",
  "thread": "replication-1",
  "node_id": "store-node-1",
  "trace_id": "abc123...",
  "span_id": "def456...",
  "message": "Write replicated to 2/3 followers"
}
```

## Log levels

| Level   | When to use                                                              | Production default |
|---------|--------------------------------------------------------------------------|--------------------|
| `ERROR` | Serious problem requiring intervention. Examples: chain integrity violation, replication timeout, signature verification failure | enabled |
| `WARN`  | Concerning but recoverable. Examples: replication lag, slow operation, retry exhaustion | enabled |
| `INFO`  | Normal operational events. Examples: leader election, segment rotation, node joining cluster | enabled |
| `DEBUG` | Detailed flow tracing. Useful for incident investigation; high volume.   | disabled |
| `TRACE` | Per-event detail. Never enabled in production.                          | disabled |

Adjust at runtime via `store.yaml`:

```yaml
observability:
  logging:
    level: INFO         # ERROR | WARN | INFO | DEBUG | TRACE
    format: json        # json (default) | text (dev only)
    output: stdout      # stdout (default) | stderr | file:/path
```

## Important log events to monitor

A short list of log messages worth surfacing in your log-aggregation alerting (in addition
to the metric-based alerts in [`alerts.yaml`](alerts.yaml)):

| Logger                                                  | Level | Message pattern                                            | What it means |
|---------------------------------------------------------|-------|------------------------------------------------------------|---------------|
| `io.onde.store.replication.MultiBackupReplicationManager` | WARN  | `phi exceeded threshold for peer ...`                       | Failure detector flagged a peer; precedes membership change |
| `io.onde.store.replication.MultiBackupReplicationManager` | ERROR | `replication hash mismatch ...`                            | Chain divergence detected — engage incident response |
| `io.onde.store.coordination.EtcdCoordinator`            | WARN  | `etcd RPC failed, retry ...`                                | Coordination plane intermittent |
| `io.onde.store.coordination.EtcdCoordinator`            | ERROR | `etcd unavailable for Xs, fencing ...`                     | Coordination plane down; cluster degrading |
| `io.onde.store.coordination.BackupPromoter`             | WARN  | `chain promotion refused ...`                               | Predecessor pin mismatch — failed leader promotion attempt |
| `io.onde.store.replication.GracePeriodManager`          | INFO  | `grace period started for ...`                              | Normal during planned restarts; investigate if frequent |
| `io.onde.store.read.DiskSpaceGuard`                     | WARN  | `disk usage above warning_threshold ...`                    | Plan capacity / archival |
| `io.onde.store.read.DiskSpaceGuard`                     | ERROR | `disk at HARD_LIMIT, refusing writes`                       | Critical — see runbook §9 |
| `io.onde.store.crypto.NodeIdentity`                     | INFO  | `loaded identity ...`                                       | Normal at startup; presence confirms key loading |
| `io.onde.store.producer.ProducerContext`                | ERROR | `signature verification failed ...`                          | Possible key mismatch or chain corruption |

For each, configure your log-aggregation tool (ELK / Loki / Splunk) to alert on rate or
recurrence.

## Tracing

Onde Store can emit OpenTelemetry traces if configured:

```yaml
observability:
  tracing:
    enabled: true
    endpoint: "http://otel-collector:4317"
    service_name: "onde-store"
    sample_rate: 0.1            # 10% of requests
```

> **Status note:** the YAML schema documented above is the *target* schema; tracing wiring
> in `0.1.0-SNAPSHOT` is partial — basic span emission is in place via the Micrometer +
> OpenTelemetry binders but per-operation spans (`onde.store.write`, `onde.store.replicate`,
> `onde.store.sign`) are not yet manually instrumented in Store source code. First
> customer engagement that wants distributed tracing will trigger the per-span
> instrumentation. Until then, the `trace_id` / `span_id` in log lines reflects whatever
> upstream context is propagated by the gRPC + Micrometer integration.

When fully wired, the planned key spans:

- `onde.store.write` — single write end-to-end
- `onde.store.replicate` — replication to one peer
- `onde.store.sign` — ECDSA signing (covered by `EventSigner` from
  `onde-sdk-java-core`)
- `onde.store.merkle.compute` — Merkle root computation
- `onde.store.read` — read query

## Log aggregation

Recommended: ship logs to your existing log aggregation (Elasticsearch / Loki / Splunk) via
standard container log forwarding. Onde Store has **no** built-in log aggregation —
intentional — operators use whatever existing infrastructure they already trust.

For Kubernetes deployments, the StatefulSet writes to `stdout`; configure your cluster's
log forwarder (Fluentd, Vector, Promtail, etc.) to ship those logs with the standard
Kubernetes pod metadata attached.
