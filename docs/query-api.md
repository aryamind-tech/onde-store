# Query API (F-STORE-QUERY-1)

`OndeQueryService` exposes the in-process `QueryBuilder` (D45.4) as three
unary gRPC RPCs. Each RPC returns a page of 32-byte primary-event hashes
plus an opaque cursor for continuation. Full event envelopes are NOT
returned by this service — fetch them via the existing `Pull` RPC on
`OndeNodeService` if you need them.

## Proto

`onde-store/store-server/src/main/proto/onde_query.proto`. Java stubs are
generated under the package `io.onde.proto.query`.

```proto
service OndeQueryService {
    rpc QueryByEventType(QueryByEventTypeRequest) returns (QueryEventsResponse);
    rpc QueryBySequence(QueryBySequenceRequest)   returns (QueryEventsResponse);
    rpc QueryBySchema(QueryBySchemaRequest)       returns (QueryEventsResponse);
}
```

## Routing

v0.1.x routes all queries to the primary. Backups reject
`OndeQueryService` RPCs with `UNAVAILABLE` until promoted — see
`BackupQueryServiceImpl`. Clients discover the current primary the same
way producers do for `Append`: via etcd-based discovery.

F-STORE-QUERY-3 may relax this in a future release; current measurement
shows the primary architecturally supports concurrent read traffic
without write contention (see `benchmarks/query-baseline.md`).

## Authentication

mTLS reuse from `OndeNodeService`. When the node is configured with
`tlsEnabled(true)`, the query service inherits the same Netty SslContext.
When `tlsEnabled(false)` (current test/baseline default), the service is
plaintext. There is no per-RPC token or per-tenant authorization in v0.1.x.

## Hash-only response contract

Each RPC returns `repeated bytes event_hashes` — 32-byte SHA-256s of the
matching primary events, in the natural order of the underlying RocksDB
column family.

Rationale:

- Mirrors the in-process `QueryResult` contract (also hash-only).
- Bandwidth-efficient: 1 000 hashes = 32 KiB on the wire.
- Decouples query latency from segment-read latency (the index lives in
  RocksDB; full events live in mmap'd segments — fetching N events is a
  separate concern handled by the existing `Pull` RPC).

To fetch full events, chain the hashes through `Pull` against
`OndeNodeService`. A future v0.2 may add an `expand_payload` boolean to
the request — that change is additive and does not break existing
clients.

## Pagination

Cursor-based, opaque to clients. The server encodes a 2-byte prefix
(`[1B version][1B rpc_discriminator]`) followed by the raw RocksDB key
to resume from. Clients pass the cursor back verbatim in
`QueryEventsResponse.next_cursor` on every subsequent request until the
server returns an empty `next_cursor`.

Cursors are not portable across RPCs: a `QueryByEventType` cursor passed
to `QueryBySequence` returns `INVALID_ARGUMENT`. The 1-byte version
prefix also lets us invalidate stale cursors after a future key-layout
change.

LSM iterators are weakly-consistent: events appended after the cursor
was issued may appear in subsequent pages (correct, expected behaviour).
Events at HLCs ≤ the cursor never re-appear in the same scan — pagination
is monotonic forward.

### Page size

| Field | Default | Max |
|---|---|---|
| `page_size` | 100 | 1000 |

`page_size ≤ 0` is replaced with the default (100); `page_size > 1000`
is rejected with `INVALID_ARGUMENT`.

## Error codes

| Status | Condition |
|---|---|
| `OK` | Query succeeded. |
| `INVALID_ARGUMENT` | Empty event_type, inverted ranges (`from_hlc > to_hlc`), schema_hash wrong length, page_size > 1000, malformed cursor, cursor RPC mismatch. |
| `NOT_FOUND` | `producer_id` doesn't match the producer served by this node. |
| `FAILED_PRECONDITION` | The producer has no attached `IndexManager` (production wiring missing). |
| `UNAVAILABLE` | This node is a backup. Query the primary. |
| `INTERNAL` | Index read failed unexpectedly. |

## Example call (Java SDK)

```java
ManagedChannel channel = NettyChannelBuilder
    .forAddress("primary.example.com", 9091)
    .useTransportSecurity()
    .build();
OndeQueryServiceGrpc.OndeQueryServiceBlockingStub stub =
    OndeQueryServiceGrpc.newBlockingStub(channel);

ByteString cursor = ByteString.EMPTY;
List<byte[]> allHashes = new ArrayList<>();
while (true) {
    QueryEventsResponse r = stub.queryByEventType(
        QueryByEventTypeRequest.newBuilder()
            .setProducerId("payments")
            .setEventType("payment.processed")
            .setFromHlc(t0)
            .setToHlc(t1)
            .setPageSize(500)
            .setCursor(cursor)
            .build());
    for (ByteString h : r.getEventHashesList()) {
        allHashes.add(h.toByteArray());
    }
    if (r.getNextCursor().isEmpty()) break;
    cursor = r.getNextCursor();
}
```

## Performance baseline

See `benchmarks/query-baseline.md`. Single-machine in-JVM measurements
ship as operational telemetry, not as a customer-facing SLA. Pin SLA
numbers with the first pilot, on representative hardware.

## Wiring requirements

For the query service to return populated results in production, the
producer must have an `IndexManager` attached before any append:

```java
ProducerContext producer = ProducerContext.open(...);
RocksDbIndex index = new RocksDbIndex(indexPath);
IndexManager mgr = new IndexManager(index, /* initialSeq */ 0L, /* ownsIndex */ true);
producer.attachIndexManager(mgr);
```

`OndeNodeServer.start()` registers `OndeQueryService` automatically. If
no `IndexManager` is attached, the service still binds but every RPC
returns `FAILED_PRECONDITION` until the wiring lands — failures surface
loudly instead of returning silently-empty results.

To populate `cf_type_time` (which `QueryByEventType` reads), the
application must supply the `event_type` argument via the new
`writeEvent(byte[] payload, String eventType, byte[] idempotencyToken,
List<EventHash> intendedAfter)` overload. The pre-existing
`writeEvent(byte[])` overload still works but indexes the event with an
empty event_type, so it is queryable by sequence and by schema but not
by event_type.
