# Onde Store — public API vs internal classification (CANDIDATE)

**Status:** Phase 1 of prompt PO.03. **Awaiting Othman's review at Gate 1 before any code moves.**

Resolves the Phase 2 work that 08.05 deferred (per `onde/docs/findings.md` Finding #11): classify
the 77 top-level public types in `io.onde.store.*` into stable PUBLIC API and INTERNAL
implementation.

## Method

For each top-level class/interface/enum/record/annotation in `io.onde.store.*` (77 types — slightly
higher than the 67 the 08.05 finding cited; difference is due to organic growth since that audit),
four signals were collected:

- **Signal A** — imported by `onde-sdk-java` (Apache 2.0). Should be **0** (license boundary).
- **Signal B** — imported by `onde-sdk-java-pro`, `onde-cli`, `onde-adapters`, `onde-connect`,
  `onde-contracts`, or `onde-witness`. Cross-module commercial-API surface.
- **Signal C** — gRPC service implementation class (extends `*Grpc.*ImplBase`) OR appears in a
  proto file as a referenced type.
- **Signal D** — read by Jackson YAML config schema. **N/A for Store** — it has no Jackson
  YAML loader (configuration is constructor injection of `OndeNodeServerConfig` — a Java
  `record` populated programmatically, not from a YAML file).

In addition to the explicit signals, the following architectural rules drove "PUBLIC" decisions:

- **Server / Main / ServiceImpl entry points** stay PUBLIC (callers instantiate or extend them).
- **Checked exceptions thrown by public methods** stay PUBLIC (Java semantics).
- **Method parameter and return types of any public method on a public type** stay PUBLIC
  (Java semantics — callers need to name the types).
- **Pluggable interfaces** with multiple implementations and dependency-injection sites
  (`CoordinationStore`, `CorruptionListener`) stay PUBLIC as extension points.
- **Customer-facing annotations** (`@OndeConsumer`) stay PUBLIC.

A type is INTERNAL by default if all signals are False AND it is not pulled into the API closure
by one of the architectural rules above.

## Signal A audit (license boundary)

```bash
$ cd onde-sdk-java && git grep -h "^import io.onde.store" src/
(no results)
```

**Clean.** The single match the raw `git grep` produced
(`src/test/java/io/onde/sdk/EventSignerSmokeTest.java`) is a Javadoc comment string, not an
actual import. Onde-sdk-java-core has zero compile-time dependencies on `io.onde.store.*`.

## Signal B audit (cross-module commercial use)

```text
onde-sdk-java-pro imports of io.onde.store.*:
  io.onde.store.crypto.KeyManager
  io.onde.store.producer.ProducerContext

onde-cli imports of io.onde.store.*:
  io.onde.store.crypto.KeyManager
  io.onde.store.producer.ProducerContext
  io.onde.store.tag.TagRegistry
  io.onde.store.witness.WitnessRunner
  io.onde.store.witness.analysis.AnalysisFlag

onde-adapters / onde-connect / onde-contracts / onde-witness imports of io.onde.store.*:
  (none)
```

Five Store types form the externally-imported API surface. All are confirmed PUBLIC.

## Classification table

Legend: **A**=sdk-core import, **B**=cross-module import, **C**=gRPC service / proto, **D**=YAML
config (N/A for Store). Recommendation derives from the signals plus the architectural rules
documented above.

### Package `io.onde.store` (top-level, 7 types)

| Type | A | B | C | D | Recommendation | Rationale |
|------|---|---|---|---|----------------|-----------|
| BackupNodeServer | no | no | yes | n/a | **PUBLIC** | Backup-node entry point; embeddable server class |
| BackupNodeServiceImpl | no | no | yes | n/a | **PUBLIC** | gRPC service impl (extends `BackupNodeServiceGrpc.BackupNodeServiceImplBase`) |
| ConfigValidation | no | no | no | n/a | INTERNAL | Helper called only from internal `OndeNodeServer` / coordination plumbing |
| OndeNodeMain | no | no | yes | n/a | **PUBLIC** | `main()` entry point — CLI-invocable |
| OndeNodeServer | no | no | yes | n/a | **PUBLIC** | Embeddable server; primary public Java API for hosting a Store node |
| OndeNodeServerConfig | no | no | yes | n/a | **PUBLIC** | Record passed to every `OndeNodeServer.start*()` factory |
| OndeNodeServiceImpl | no | no | yes | n/a | **PUBLIC** | gRPC service impl |

### Package `io.onde.store.cas` (2 types)

| Type | A | B | C | D | Recommendation | Rationale |
|------|---|---|---|---|----------------|-----------|
| CasStore | no | no | no | n/a | **PUBLIC** | Returned by `ProducerContext` public methods; used in test fixtures |
| CasStoreException | no | no | no | n/a | **PUBLIC** | Thrown by public `OndeNodeServiceImpl` methods |

### Package `io.onde.store.compromise` (2 types)

| Type | A | B | C | D | Recommendation | Rationale |
|------|---|---|---|---|----------------|-----------|
| KeyCompromiseRegistry | no | no | no | n/a | **PUBLIC** | Returned by `ProducerContext.compromiseRegistry()` |
| KeyCompromiseScanner | no | no | no | n/a | INTERNAL | Background scanner wired only inside the server |

### Package `io.onde.store.content` (1 type)

| Type | A | B | C | D | Recommendation | Rationale |
|------|---|---|---|---|----------------|-----------|
| EventContentFetcher | no | no | no | n/a | INTERNAL | Internal content-ref fetcher used by witness pipeline only |

### Package `io.onde.store.coordination` (9 types)

| Type | A | B | C | D | Recommendation | Rationale |
|------|---|---|---|---|----------------|-----------|
| ActiveSet | no | no | no | n/a | INTERNAL | Internal record describing an in-memory active-set snapshot |
| ActiveSetManager | no | no | no | n/a | INTERNAL | Internal coordination plumbing |
| ActiveSetMembershipCheck | no | no | no | n/a | **PUBLIC** | Passed to `OndeNodeServer.startWithActiveSet()` as a public parameter |
| BackupPromoter | no | no | no | n/a | INTERNAL | Internal etcd lease helper |
| CoordinationStore | no | no | no | n/a | **PUBLIC** | Pluggable interface; multiple implementations injected at server construction |
| EtcdCoordinator | no | no | no | n/a | INTERNAL | Internal etcd-specific implementation of CoordinationStore |
| EtcdUnavailableException | no | no | no | n/a | INTERNAL | Thrown only inside EtcdCoordinator |
| JsonStrings | no | no | no | n/a | INTERNAL | Already package-private — pure helper |
| PrimarySelfCheck | no | no | no | n/a | **PUBLIC** | Passed to `OndeNodeServer.startWithSelfCheck()` |

### Package `io.onde.store.crypto` (4 types)

| Type | A | B | C | D | Recommendation | Rationale |
|------|---|---|---|---|----------------|-----------|
| KeyManager | no | **yes** (cli, sdk-pro) | no | n/a | **PUBLIC** | Signal B — cross-module commercial API |
| NodeIdentity | no | no | no | n/a | INTERNAL | Internal node-identity helper |
| PassphraseProvider | no | no | no | n/a | **PUBLIC** | Used by callers to supply key passphrases (env, prompt); referenced from `OndeNodeMain` |
| WrongPassphraseException | no | no | no | n/a | **PUBLIC** | Thrown by public `KeyManager` methods |

### Package `io.onde.store.detection` (4 types)

| Type | A | B | C | D | Recommendation | Rationale |
|------|---|---|---|---|----------------|-----------|
| ClusterMetrics | no | no | no | n/a | INTERNAL | Internal observability accumulator |
| HeartbeatService | no | no | no | n/a | INTERNAL | Internal heartbeat sender |
| PhiAccrualDetector | no | no | no | n/a | INTERNAL | Internal failure detector |
| ReplicationMetrics | no | no | no | n/a | INTERNAL | Internal observability accumulator |

### Package `io.onde.store.health` (4 types)

| Type | A | B | C | D | Recommendation | Rationale |
|------|---|---|---|---|----------------|-----------|
| DiskFullException | no | no | no | n/a | **PUBLIC** | Thrown by public write methods |
| DiskSpaceGuard | no | no | no | n/a | **PUBLIC** | Returned by `OndeNodeServer.diskSpaceGuard()` |
| NodeHealthState | no | no | no | n/a | **PUBLIC** | Returned by `OndeNodeServer.nodeHealth()` |
| NodeNotWritableException | no | no | no | n/a | **PUBLIC** | Thrown by public write methods |

### Package `io.onde.store.merkle` (1 type)

| Type | A | B | C | D | Recommendation | Rationale |
|------|---|---|---|---|----------------|-----------|
| SegmentMerkleTree | no | no | no | n/a | INTERNAL | Internal merkle-tree builder; no caller outside store-server |

### Package `io.onde.store.migration` (9 types)

| Type | A | B | C | D | Recommendation | Rationale |
|------|---|---|---|---|----------------|-----------|
| MigrationFreeze | no | no | no | n/a | **PUBLIC** | Parameter of `OndeNodeServiceImpl.freezeAndDrain(MigrationFreeze)` |
| MigrationFreezeException | no | no | no | n/a | **PUBLIC** | Thrown by public freeze method |
| MigrationLockException | no | no | no | n/a | INTERNAL | Thrown only inside `MigrationOrchestrator` (internal) |
| MigrationOrchestrator | no | no | no | n/a | INTERNAL | Constructor takes internal `MigrationRegistry`; constructed only by `OndeMigrationServiceImpl` |
| MigrationRegistry | no | no | no | n/a | INTERNAL | In-flight migration registry |
| MigrationState | no | no | no | n/a | **PUBLIC** | Field type in public `MigrationFreeze` |
| MigrationStateMachine | no | no | no | n/a | INTERNAL | Held only by `MigrationOrchestrator` |
| OndeMigrationServiceImpl | no | no | yes | n/a | **PUBLIC** | gRPC service impl |
| TargetSession | no | no | no | n/a | INTERNAL | Internal target-side migration state |

### Package `io.onde.store.producer` (1 type)

| Type | A | B | C | D | Recommendation | Rationale |
|------|---|---|---|---|----------------|-----------|
| ProducerContext | no | **yes** (cli, sdk-pro) | no | n/a | **PUBLIC** | Signal B — primary embedding API |

### Package `io.onde.store.read` (4 types)

| Type | A | B | C | D | Recommendation | Rationale |
|------|---|---|---|---|----------------|-----------|
| CorruptSegmentException | no | no | no | n/a | INTERNAL | Thrown only by internal `SegmentReader` |
| PullHandler | no | no | no | n/a | INTERNAL | Constructed inside `OndeNodeServer.start*()`; never named by external callers |
| ReadCache | no | no | no | n/a | **PUBLIC** | Returned by `OndeNodeServer.readCache()` |
| SegmentReader | no | no | no | n/a | INTERNAL | Internal segment-file reader |

### Package `io.onde.store.replication` (4 types)

| Type | A | B | C | D | Recommendation | Rationale |
|------|---|---|---|---|----------------|-----------|
| GracePeriodManager | no | no | no | n/a | **PUBLIC** | Returned by `OndeNodeServer.gracePeriod()`; injected via factory parameter |
| MultiBackupReplicationManager | no | no | no | n/a | **PUBLIC** | Returned by `OndeNodeServer.multiBackup()`; injected via factory parameter |
| ReplicationStreamClient | no | no | no | n/a | **PUBLIC** | Parameter of `OndeNodeServer.start(config, replication)` |
| WriteUnavailableException | no | no | no | n/a | **PUBLIC** | Thrown by public write methods |

### Package `io.onde.store.schema` (2 types)

| Type | A | B | C | D | Recommendation | Rationale |
|------|---|---|---|---|----------------|-----------|
| SchemaRegistry | no | no | no | n/a | **PUBLIC** | Returned by `ProducerContext.schemas()` |
| SchemaResolver | no | no | no | n/a | INTERNAL | Internal lookup helper |

### Package `io.onde.store.segment` (7 types)

| Type | A | B | C | D | Recommendation | Rationale |
|------|---|---|---|---|----------------|-----------|
| BufferUnmapper | no | no | no | n/a | INTERNAL | Already package-private — utility |
| CorruptedSegmentException | no | no | no | n/a | INTERNAL | Internal corruption signal |
| CorruptionListener | no | no | no | n/a | **PUBLIC** | Pluggable extension point — wired by the production server, mockable in tests |
| OndeSegment | no | no | no | n/a | **PUBLIC** | Returned by `ProducerContext.segment()` |
| SegmentFullException | no | no | no | n/a | INTERNAL | Internal capacity signal |
| SegmentHeader | no | no | no | n/a | INTERNAL | Internal on-disk header parser |
| SegmentManager | no | no | no | n/a | **PUBLIC** | Returned by `ProducerContext.segments()` (currently leaks via getter; marked PUBLIC to preserve API per "no refactoring" rule) |

### Package `io.onde.store.sharding` (8 types)

| Type | A | B | C | D | Recommendation | Rationale |
|------|---|---|---|---|----------------|-----------|
| EtcdShardCoordinator | no | no | no | n/a | INTERNAL | Etcd-specific implementation of ShardCoordinator |
| EwmaRateMonitor | no | no | no | n/a | INTERNAL | Internal rate observer |
| InMemoryShardCoordinator | no | no | no | n/a | INTERNAL | In-memory implementation of ShardCoordinator |
| OndeConsumer | no | no | no | n/a | **PUBLIC** | Customer-facing annotation: `@OndeConsumer(from = "payments")` |
| ShardCoordinator | no | no | no | n/a | INTERNAL | Interface, but no external implementation site is exposed; both impls are internal |
| ShardManager | no | no | no | n/a | INTERNAL | Internal shard lifecycle manager |
| ShardManagerConfig | no | no | no | n/a | INTERNAL | Internal config record |
| ShardRouter | no | no | no | n/a | INTERNAL | Internal routing helper |

### Package `io.onde.store.tag` (1 type)

| Type | A | B | C | D | Recommendation | Rationale |
|------|---|---|---|---|----------------|-----------|
| TagRegistry | no | **yes** (cli) | no | n/a | **PUBLIC** | Signal B — operator CLI's `tag` subcommand uses it |

### Package `io.onde.store.witness` (3 types)

| Type | A | B | C | D | Recommendation | Rationale |
|------|---|---|---|---|----------------|-----------|
| NativeProofGenerator | no | no | no | n/a | INTERNAL | Internal proof-generation helper |
| OndeStoreEventSource | no | no | no | n/a | INTERNAL | Internal event-source adapter for native witness mode |
| WitnessRunner | no | no | no | n/a | **PUBLIC** | Signal B — operator CLI's `witness` subcommand runs it |

### Package `io.onde.store.witness.analysis` (4 types)

| Type | A | B | C | D | Recommendation | Rationale |
|------|---|---|---|---|----------------|-----------|
| AnalysisFlag | no | **yes** (cli) | no | n/a | **PUBLIC** | Signal B — flag enum read by operator CLI |
| CausalLinkAssessor | no | no | no | n/a | INTERNAL | Internal analyzer |
| CommitmentTimingAnalyzer | no | no | no | n/a | INTERNAL | Internal analyzer |
| CorroborationComputer | no | no | no | n/a | INTERNAL | Internal analyzer |

## Summary

| Bucket | Count |
|--------|-------|
| PUBLIC API | 37 |
| INTERNAL | 40 |
| **Total** | **77** |

## Open questions for Othman

1. **`SegmentManager` leaks via `ProducerContext.segments()`.** Currently this forces it PUBLIC.
   Refactoring to hide the getter is a separate prompt per PO.03's "no refactoring" rule. Confirm
   leaving as PUBLIC for `0.1.0`?

2. **`ShardCoordinator` interface and its impls.** Marked all three INTERNAL on the assumption no
   customer implements a custom shard coordinator. Confirm — or should `ShardCoordinator` stay
   PUBLIC as a future extension point even though no external caller currently uses it?

3. **`MigrationOrchestrator` / `MigrationStateMachine` / `MigrationLockException`.** Marked
   INTERNAL because `MigrationOrchestrator`'s constructor takes the internal `MigrationRegistry`,
   making it un-constructable from outside store-server. Confirm — or should the migration state
   types stay PUBLIC for observability tooling that wants to read state transitions?

4. **`PassphraseProvider`.** Marked PUBLIC because operators may supply passphrases via the env
   var `ONDE_KEY_PASSPHRASE` it defines. Confirm — or treat it as INTERNAL since the env var is
   the actual contract and the Java class can be hidden?

5. **`PullHandler`.** Marked INTERNAL even though it's referenced from `OndeNodeServiceImpl`'s
   imports — the only construction sites are inside `store-server`. Confirm.

6. **Total count discrepancy.** The 08.05 finding cited 67 public types; the audit found 77.
   Difference is mostly natural growth (new exception types, new health classes, new analysis
   flags) plus a few records I'm counting that may have been excluded by the earlier audit. Not
   load-bearing for the decision but flagged for completeness.

## What this prompt does NOT touch

- LICENSE / NOTICE files (already aligned by 09.03 / PO.02).
- Refactoring or simplifying the public API surface (separate prompt).
- Setting up `ArchUnit` / `jdeps` enforcement to prevent future imports of
  `io.onde.store.internal.*` from outside the package (separate prompt; PO.02-style follow-up).
- Same exercise for `onde-witness` or other modules (focused on Store; out of scope).
