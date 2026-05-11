# Onde Store Logging

> **v0.1.0 reality check.** Onde Store v0.1.0 ships with `slf4j-simple` as
> the SLF4J binding (declared in `store-server/pom.xml`). It does NOT
> emit structured JSON logs by default, has no YAML logging config, and
> does not ship with a `JsonLogger` or `LogstashEncoder`. Several critical
> events (license verification, mTLS preflight, time-anchoring startup,
> disk-guard transitions, node-health transitions, multi-backup failover)
> are emitted via `System.out.printf` / `System.err.printf` with bracketed
> tag prefixes — they are reliable but not structured.
>
> A future release adds a logback configuration and a JSON layout. Until
> then this document describes what's actually emitted and how to consume
> it. Audited against `0.1.0-SNAPSHOT` on 2026-05-09.

## Format at v0.1.0

### `slf4j-simple` lines (a small subset of components — anchor scheduler + emitter)

```
[main] INFO  io.onde.store.anchor.StoreTimeAnchorScheduler - started, cadence=PT15M
[anchor-scheduler] WARN  io.onde.store.anchor.DefaultStoreAnchorEmitter - TSA endpoint freetsa.org returned 503; failing over
```

`slf4j-simple` defaults: writes to `System.err`, level `INFO` and above,
no thread name unless `org.slf4j.simpleLogger.showThreadName=true` is set
on the JVM command line. To raise the bar, pass system properties:

```bash
-Dorg.slf4j.simpleLogger.defaultLogLevel=info
-Dorg.slf4j.simpleLogger.showDateTime=true
-Dorg.slf4j.simpleLogger.dateTimeFormat=yyyy-MM-dd'T'HH:mm:ss.SSSZ
-Dorg.slf4j.simpleLogger.showThreadName=true
-Dorg.slf4j.simpleLogger.showLogName=true
```

For a JSON-structured pipeline, swap the binding (see [Switching to a
structured logger](#switching-to-a-structured-logger) below) — that is
the only path at v0.1.0 to feed Elasticsearch / Loki / Splunk natively.

### `System.err.printf` operational events (the larger surface)

The following events are emitted directly to `stderr` with a bracketed
tag (they are NOT routed through SLF4J and are NOT subject to log-level
filtering):

| Tag prefix         | Source                                              | Trigger |
|--------------------|-----------------------------------------------------|---------|
| `[license]`        | `OndeNodeMain.verifyLicense(...)`                   | Startup; emits `verified: customer=…, tier=…, expires_at=…` (or `FATAL` on rejection). |
| `[telemetry]`      | `OndeNodeMain.main(...)`                            | Startup; reports whether telemetry is opted in. |
| `[mtls]`           | `OndeNodeServer.start(...)`                         | When `tlsEnabled=false`; warns plaintext gRPC. |
| `[time-anchoring]` | `OndeNodeServer.start(...)`                         | When the bundled-default anchor scheduler is active, or when scheduler construction fails. |
| `[startup-audit]`  | `OndeNodeServer.start(...)`                         | When the active-set metadata gap count is > 0 at startup. |
| `[node-health]`    | `NodeHealthState`                                   | Mode transitions (OPERATIONAL → READ_ONLY → FAILED). |
| `[disk-guard]`     | `DiskSpaceGuard`                                    | OK ↔ WARNING ↔ BLOCKED transitions. |
| `[mbrm]`           | `MultiBackupReplicationManager`                     | Failover state machine transitions. |

These messages are intentionally human-readable and survive even if SLF4J
is misconfigured. Container log forwarders pick them up automatically
because they're on `stderr`.

### Standard `System.out.printf` startup banner

```
[onde] node node-0 listening on :7000 (data=/var/onde, producer=default/0)
```

Single line per process; useful as a "process is alive" probe in your
log aggregator.

## Log levels (`slf4j-simple` channel)

| Level   | When used                                                                       | Production default |
|---------|---------------------------------------------------------------------------------|--------------------|
| `ERROR` | Operations that failed and require operator attention                           | enabled |
| `WARN`  | Recoverable problems (TSA endpoint failover, retry after transient error)       | enabled |
| `INFO`  | Normal operational events (anchor scheduler started, anchor emitted)            | enabled |
| `DEBUG` | Detailed flow tracing                                                           | disabled |
| `TRACE` | Per-event detail                                                                | disabled |

Adjust at runtime via JVM system properties (see above) or a logback
overlay (see [Switching to a structured logger](#switching-to-a-structured-logger)).

## Important events to monitor

A short list of strings worth alerting on in your log-aggregation tool
(in addition to the metric-based alerts in [`alerts.yaml`](alerts.yaml)):

| Source / channel                                            | Match                                                  | What it means |
|-------------------------------------------------------------|--------------------------------------------------------|---------------|
| `[license]` stderr                                          | `FATAL: license …`                                     | License rejected; node will exit with code 2 — do NOT restart in a tight loop. |
| `[license]` stderr                                          | `verified: customer=…, expires_at=…`                   | Confirm the `expires_at` field is more than 60 days out at every restart. |
| `[mtls]` stderr                                             | `tlsEnabled=false on node …`                           | Plaintext gRPC; production should never see this. |
| `[startup-audit]` stderr                                    | `… events have no active-set metadata`                 | Provenance gap — see `onde.metadata.active_set.gap_count` metric. |
| `[time-anchoring]` stderr                                   | `failed to start anchor scheduler …`                   | Time-anchoring is off; chain is unanchored externally until restart with fix. |
| `[node-health]` stderr                                      | `entering READ_ONLY` / `entering FAILED`               | Chain corruption or unrecoverable startup; engage incident response. |
| `[disk-guard]` stderr                                       | `BLOCKED` (any transition into)                        | Writes refused. See operations runbook §9. |
| `[mbrm]` stderr                                             | Any output                                             | Failover state-machine activity; investigate sustained activity. |
| `io.onde.store.anchor.StoreTimeAnchorScheduler` (SLF4J)     | `WARN`/`ERROR` lines                                   | Anchor cadence missed or every TSA failed; chain unanchored externally. |
| `io.onde.store.anchor.DefaultStoreAnchorEmitter` (SLF4J)    | `WARN`/`ERROR` lines                                   | TSA round-trip failed for a single attempt; the scheduler retries with the next endpoint. |

Configure your log-aggregation tool (ELK / Loki / Splunk / CloudWatch)
to alert on rate or recurrence for each row.

## Tracing — NOT shipped at v0.1.0

Onde Store does **not** ship OpenTelemetry instrumentation at v0.1.0:

- No `opentelemetry-api` / `opentelemetry-sdk` dependency in
  `store-server/pom.xml`.
- No `Tracer` / `Span` calls in the source tree.
- No `observability.tracing` config block in `OndeNodeServerConfig`.
- No `trace_id` / `span_id` fields populated by Onde code (the SLF4J MDC
  is empty unless an upstream gRPC interceptor sets it from the
  customer's trace context).

For distributed tracing today, customers wire their own spans from the
SDK side (`onde-sdk-java-core` does not block trace-context propagation
on the gRPC channel). Server-side per-operation spans (`onde.store.write`,
`onde.store.replicate`, `onde.store.sign`) are **planned** but not
implemented. The first customer engagement that requires distributed
tracing will trigger their implementation; until then, treat tracing as
"customer wiring" only.

## Log aggregation

Onde Store has no built-in log aggregation. Use the same forwarding
pipeline you use for every other service:

- **Kubernetes**: stdout/stderr → cluster log forwarder (Fluent Bit,
  Vector, Promtail, …) → your aggregator.
- **Docker Compose**: the daemon's logging driver (`json-file`,
  `journald`, `gelf`, `splunk`, …).
- **systemd**: `journalctl -u onde-store.service`; ship via
  `journald-to-X` shippers.

The bracketed `[…]` tags make stream-grouping rules easy to author —
e.g. a Splunk SPL `index=onde "[disk-guard]" "BLOCKED"` recipe surfaces
every disk-blocked transition without needing structured fields.

## Switching to a structured logger

`store-server`'s `slf4j-simple` binding is intentional v0.1.0
minimalism. To opt into structured JSON, replace the binding at
deployment time:

1. Exclude `slf4j-simple` from the `store-server` artifact in your
   POM/Gradle build.
2. Add a logback-classic + `LogstashEncoder` (or your choice of JSON
   layout) on the classpath.
3. Drop a `logback.xml` into the JVM's classpath that emits JSON to
   stdout. Example fields worth including:
   ```xml
   <encoder class="net.logstash.logback.encoder.LogstashEncoder">
     <customFields>{"service":"onde-store","node_id":"${ONDE_NODE_ID}"}</customFields>
   </encoder>
   ```
4. Set `ONDE_NODE_ID` in the container environment.

This swap covers the SLF4J channel only — the `System.err.printf` events
above continue to come out as plain text on stderr. Most aggregators
treat unstructured stderr lines as a `message` field automatically.

## See also

- [`metrics.md`](metrics.md) — what the in-process Micrometer registry exposes.
- [`alerts.yaml`](alerts.yaml) — Prometheus alerting rules (which assume
  exporter wiring per metrics.md).
- [`grafana-dashboard.json`](grafana-dashboard.json) — reference dashboard.
- [`../operations.md`](../operations.md) — incident-response procedures
  referenced from log-derived alerts.
- [`../deployment.md`](../deployment.md) — initial cluster deployment.
