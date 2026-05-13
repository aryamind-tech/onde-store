# Query API (F-STORE-QUERY-1 + ergonomics extensions)

`OndeQueryService` exposes the in-process `QueryBuilder` (D45.4) as gRPC
RPCs. v0.1.x ships seven RPCs:

- 3 paginated single-dimension query RPCs (event_type, sequence, schema)
- 1 composed AND query over 2 dimensions (`QueryComposed`)
- 3 count RPCs (one per dimension)

Each query RPC returns a page of 32-byte event hashes plus an opaque
cursor. The `expand_payload` flag (added per ergonomics extension)
attaches full `OndeEventProto` envelopes to the response when set,
saving a round-trip to the `Pull` RPC on `OndeNodeService`.

## Proto

`onde-store/store-server/src/main/proto/onde_query.proto`. Java stubs are
generated under the package `io.onde.proto.query`.

```proto
service OndeQueryService {
    rpc QueryByEventType(QueryByEventTypeRequest) returns (QueryEventsResponse);
    rpc QueryBySequence(QueryBySequenceRequest)   returns (QueryEventsResponse);
    rpc QueryBySchema(QueryBySchemaRequest)       returns (QueryEventsResponse);
    rpc QueryComposed(QueryComposedRequest)        returns (QueryEventsResponse);
    rpc CountByEventType(CountByEventTypeRequest) returns (CountResponse);
    rpc CountBySequence(CountBySequenceRequest)   returns (CountResponse);
    rpc CountBySchema(CountBySchemaRequest)       returns (CountResponse);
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

## Response shape

Each query RPC returns `QueryEventsResponse`:

```proto
message QueryEventsResponse {
    repeated bytes event_hashes        = 1;  // 32-byte hashes, always populated
    bytes next_cursor                  = 2;  // empty = no more pages
    QueryThrottleHint throttle_hint    = 3;
    repeated io.onde.proto.OndeEventProto events = 4;  // populated when expand_payload=true
}
```

`event_hashes` is always populated. `events` is populated only when the
request sets `expand_payload=true`; the two lists are the same length
and in matching order (events[i].hash == event_hashes[i]).

## `expand_payload` flag

Setting `expand_payload=true` on any query request attaches the full
`OndeEventProto` envelope for each matched event. The server walks the
chain once per RPC to resolve the page's hashes to envelopes — O(N)
where N is the chain length. For a single-pilot v0.1.x corpus this
adds 5–15 ms vs hash-only at 10 K events.

**Page-size recommendation when `expand_payload=true`:**
clients should use `page_size` 50–100. The page_size cap stays at 1000
(no change with expand_payload), but a 1000-event page where each
envelope is multi-KB produces multi-MB gRPC frames that exceed the
default 4 MiB client-inbound limit. The server does not truncate;
clients that hit the limit reduce `page_size` and retry. There is no
`max_response_bytes` field — clients control the bandwidth trade-off
via `page_size`.

**Edge case** (rare, LSM-weakly-consistent): if a chain walk does not
find an event for a hash returned by the index, the server omits that
event from `events`. This means `events.size()` MAY be less than
`event_hashes.size()` in rare race conditions. Re-query the missing
hash via `Pull` if exact full-event delivery is required.

If you don't need full events, leave `expand_payload=false` (the
default) and chain to `Pull` only for the events you actually need.

## `QueryComposed` — AND across 2 dimensions

`QueryComposed` runs two single-dimension queries server-side and
returns their intersection. The two filters must be **different
kinds**:

```proto
message QueryComposedRequest {
    string producer_id    = 1;
    Filter first          = 2;
    Filter second         = 3;     // MUST be a different kind from first
    int32  page_size      = 4;
    bytes  cursor         = 5;
    bool   expand_payload = 6;
}

message Filter {
    oneof kind {
        EventTypeFilter event_type = 1;
        SequenceFilter  sequence   = 2;
        SchemaFilter    schema     = 3;
    }
}
```

**Result sort order.** The intersected list is sorted by
`(HLC ascending, EventHash ascending)`. The `next_cursor` carries
`(HLC, EventHash)` of the last-returned element — 42 bytes opaque.

**Memory cap.** If either dimension's pre-intersection result exceeds
**100 000 hashes**, the handler returns `RESOURCE_EXHAUSTED`. Narrow
the filter before retrying.

**Consistency.** The two dimension scans are NOT mutually
serialisable: an event landing between scan A and scan B may appear in
B's result but not A's. The intersection therefore reflects a best-
effort snapshot, not a serialisable point-in-time — same LSM-weakly-
consistent property documented for single-dimension pagination above.

**Empty side.** If either dimension returns 0 hashes, the response
is an empty page with empty `next_cursor` (not an error).

## Count RPCs

`CountByEventType`, `CountBySequence`, `CountBySchema` each return a
scalar count of matching events without materialising hashes or events:

```proto
message CountResponse {
    int64 count       = 1;  // exact in v0.1.x
    bool  approximate = 2;  // reserved; always false in v0.1.x
}
```

Implementation is O(N) keys-only iteration where N = events in the
range. For tight prefixes (single `event_type` over a narrow HLC
window) this is fast; full-corpus counts (e.g. `CountBySequence` from
0 to MAX) walk the full chain length. Recommend narrow ranges.

Future v0.2+ may opt into approximate counts via RocksDB's
`estimate-num-keys` for very large ranges — `CountResponse.approximate`
will be `true` in that case. No proto bump needed.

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
