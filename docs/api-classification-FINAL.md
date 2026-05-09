# Onde Store — public API vs internal classification (FINAL)

**Status:** Phase 2 of prompt PO.03, complete. Resolves Finding #11 in `onde/docs/findings.md`.

This document captures the final state after the human-approved Phase 1 categorization (with the
verification adjustments from Gate 1 / Gate 1.5) was applied to the source tree. All movements
are committed as a single PO.03 commit on each affected repo.

## Summary

| Bucket | Count |
|--------|------:|
| PUBLIC API top-level types | **42** |
| INTERNAL top-level types | **52** |
| **Total** | **94** |

Plus one `package-info.java` (`io.onde.store.content`) that is documentation-only (no top-level
type).

Test counts (no regression):

| Module | Before PO.03 | After PO.03 |
|--------|-------------:|------------:|
| onde-store (store-server) | 270 / 270 | 270 / 270 |
| onde-cli | 21 / 21 | 21 / 21 |
| onde-sdk-java-pro | 27 / 27 | 27 / 27 |

The pre-existing flaky `phiDetectsBackupFailureWithinOneSecond` integration test in
`GracePeriodIntegrationTest` (timing-sensitive on a busy host) passed both before and after on
this run.

## PUBLIC API — `io.onde.store.*` (42 types)

Customer-facing stable contract. Backward-compatible changes within a minor version per
`onde/docs/VERSIONING.md`.

| Package | Types |
|---------|-------|
| `io.onde.store` | `BackupNodeServer`, `OndeNodeMain`, `OndeNodeServer`, `OndeNodeServerConfig` |
| `io.onde.store.cas` | `CasStore`, `CasStoreException` |
| `io.onde.store.codec` | **`OndeEventProtoCodec`** *(new — extracted from `OndeNodeServiceImpl` to avoid the public→internal leak via `ReplicationStreamClient`)* |
| `io.onde.store.compromise` | `KeyCompromiseRegistry` |
| `io.onde.store.coordination` | `ActiveSetMembershipCheck`, `CoordinationStore`, `PrimarySelfCheck` |
| `io.onde.store.crypto` | `KeyManager`, `PassphraseProvider`, `WrongPassphraseException`, **`TlsConfig`**, **`TrustEstablishmentPolicy`**, **`TrustDecision`**, **`ClusterContext`** *(new — D46.9 / 09.10; mTLS public API)* |
| `io.onde.store.health` | `DiskFullException`, `DiskSpaceGuard`, `NodeHealthState`, `NodeNotWritableException` |
| `io.onde.store.migration` | `MigrationFreeze`, `MigrationFreezeException`, `MigrationState` |
| `io.onde.store.producer` | `ProducerContext` |
| `io.onde.store.query` | **`QueryBuilder`**, **`QueryResult`** *(new — D45.7 / 09.09; embedded query index public API)* |
| `io.onde.store.read` | `ReadCache` |
| `io.onde.store.replication` | `GracePeriodManager`, **`MultiBackupStatus`** *(new — narrow read-only interface)*, `ReplicationStreamClient`, `WriteUnavailableException` |
| `io.onde.store.schema` | `SchemaRegistry` |
| `io.onde.store.segment` | `CorruptionListener`, `OndeSegment`, **`SegmentDirectory`** *(new — narrow read-only interface)*, `SegmentFullException` |
| `io.onde.store.sharding` | `OndeConsumer` (annotation) |
| `io.onde.store.tag` | `TagRegistry` |
| `io.onde.store.witness` | `WitnessRunner` |
| `io.onde.store.witness.analysis` | `AnalysisFlag` |

## INTERNAL — `io.onde.store.internal.*` (52 types)

Implementation details. May change in any release without notice. Customer code MUST NOT import
from `io.onde.store.internal.*`.

| Package | Types |
|---------|-------|
| `io.onde.store.internal` | `BackupNodeServiceImpl`, `ConfigValidation`, `OndeNodeServiceImpl` |
| `io.onde.store.internal.compromise` | `KeyCompromiseScanner` |
| `io.onde.store.internal.content` | `EventContentFetcher` |
| `io.onde.store.internal.coordination` | `ActiveSet`, `ActiveSetManager`, `BackupPromoter`, `EtcdCoordinator`, `EtcdUnavailableException`, `JsonStrings` |
| `io.onde.store.internal.crypto` | `NodeIdentity`, **`NodeCertManager`**, **`NodeTrustLog`**, **`NodeTrustStore`**, **`MtlsHandshake`**, **`TrustOnFirstConnectPolicy`** *(new — D46.9 / 09.10; mTLS implementation)* |
| `io.onde.store.internal.detection` | `ClusterMetrics`, `HeartbeatService`, `PhiAccrualDetector`, `ReplicationMetrics` |
| `io.onde.store.internal.index` | **`IndexManager`**, **`RocksDbIndex`**, **`RocksDbIndexException`** *(new — D45.7 / 09.09; embedded query index implementation)* |
| `io.onde.store.internal.merkle` | `SegmentMerkleTree` |
| `io.onde.store.internal.migration` | `MigrationLockException`, `MigrationOrchestrator`, `MigrationRegistry`, `MigrationStateMachine`, `OndeMigrationServiceImpl`, `TargetSession` |
| `io.onde.store.internal.read` | `CorruptSegmentException`, `PullHandler`, `SegmentReader` |
| `io.onde.store.internal.replication` | `MultiBackupReplicationManager` |
| `io.onde.store.internal.schema` | `SchemaResolver` |
| `io.onde.store.internal.segment` | `BufferUnmapper`, `CorruptedSegmentException`, `SegmentHeader`, `SegmentManager` |
| `io.onde.store.internal.sharding` | `EtcdShardCoordinator`, `EwmaRateMonitor`, `InMemoryShardCoordinator`, `ShardCoordinator`, `ShardManager`, `ShardManagerConfig`, `ShardRouter` |
| `io.onde.store.internal.witness` | `NativeProofGenerator`, `OndeStoreEventSource` |
| `io.onde.store.internal.witness.analysis` | `CausalLinkAssessor`, `CommitmentTimingAnalyzer`, `CorroborationComputer` |

## Deviations from approved Phase 1 categorization

All Gate 1 + Gate 1.5 approvals were applied exactly as authorized. One late adjustment was made
during execution that was NOT in the original Phase 1 candidate document:

### `SegmentFullException` reclassified PUBLIC → kept in `io.onde.store.segment`

The Phase 1 candidate listed `SegmentFullException` as INTERNAL. During Phase 2 the
mechanical-move script flagged that `OndeSegment.append()` — a public method on the PUBLIC
`OndeSegment` class — declares `throws SegmentFullException` *specifically* (not the broader
`throws IOException`). Per Java's checked-exception semantics, the type appears verbatim in
the public method signature; callers must be able to name it to declare or catch it. The class
therefore stays in `io.onde.store.segment` (PUBLIC).

**Java checked-exception semantics force this PUBLIC because it appears in the throws clause of
`OndeSegment.append()`, a method on a PUBLIC type. This establishes precedent: exception types
thrown by public methods are public, regardless of where the exception is conceptually
defined.** The same rule applied throughout this classification — every PUBLIC exception in
the table above is in `io.onde.store.X` (rather than `internal.X`) because it is named in the
throws clause of at least one public method.

`CorruptedSegmentException` is the contrasting case: `OndeSegment.read()` declares only
`throws IOException`, and `CorruptedSegmentException extends IOException`. Callers handle it
as the broader supertype; the subclass is an implementation detail. INTERNAL is therefore
correct for that one. Same logic for `CorruptSegmentException` (a `RuntimeException`, never
in any throws clause) and `EtcdUnavailableException` (only thrown inside the moved
`EtcdCoordinator` class).

## Refactor decisions executed

The following narrowing refactors were applied per Gate 1.5 approval (no follow-up debt for v0.1.0
tagging):

1. **`SegmentDirectory` interface** in `io.onde.store.segment` — the read-only view returned from
   `ProducerContext.segments()`. `SegmentManager` (now internal) `implements SegmentDirectory`.
   `ProducerContext.segments()` return type narrowed to `SegmentDirectory`.

2. **`MultiBackupStatus` interface** in `io.onde.store.replication` — the read-only view returned
   from `OndeNodeServer.multiBackup()`. `MultiBackupReplicationManager` (now internal)
   `implements MultiBackupStatus`. `OndeNodeServer.multiBackup()` return type narrowed to
   `MultiBackupStatus`.

3. **`OndeEventProtoCodec` utility** in `io.onde.store.codec` — the wire-encoding methods
   (`toProto`/`fromProto`) extracted from `OndeNodeServiceImpl` (now internal) so the PUBLIC
   `ReplicationStreamClient` no longer needs to import an internal class for serialization.
   `OndeNodeServiceImpl.toProto/fromProto` are kept as `@Deprecated` thin delegates so any
   forgotten internal caller still compiles; new code should use `OndeEventProtoCodec` directly.

4. **`ClusterMetrics.register()` parameter narrowed** from
   `MultiBackupReplicationManager` to `MultiBackupStatus`. `ClusterMetrics` is itself INTERNAL,
   but it's instantiated from tests in different packages — the narrowing keeps the
   internal-to-internal API consistent with the public-facing `multiBackup()` return type.

5. **`ReadCache` parameter narrowed** from `SegmentManager` to `SegmentDirectory`. Required to
   keep PUBLIC `ReadCache.create()` from leaking the internal `SegmentManager` in its
   parameter list.

6. **`BufferUnmapper` visibility** raised from package-private to `public final class`. Required
   because its caller `OndeSegment` is PUBLIC (stays in `io.onde.store.segment`) while
   `BufferUnmapper` moved to `io.onde.store.internal.segment`.

## Test access strategy

Per the Gate 1.5 verification, all tests live in the same Maven module (`store-server`). No
public `@VisibleForTesting` accessors were added on `OndeNodeServer` or `ProducerContext`.

- **Same-package tests** (e.g., `MultiBackupReplicationManagerTest` in `io.onde.store.replication`)
  added an `import io.onde.store.internal.replication.MultiBackupReplicationManager;` to import
  the moved concrete class directly.

- **Cross-package tests** (e.g., `ThreeNodeClusterIntegrationTest` in `io.onde.store.cluster`) cast
  the narrowed return value: `((MultiBackupReplicationManager) primary.multiBackup()).addBackup(...)`.

- **Two test files were moved to internal packages** because they exercise package-private members
  of moved types:
  - `JsonStringsTest`: `io.onde.store.coordination` → `io.onde.store.internal.coordination`
  - `SegmentManagerTest`: `io.onde.store.segment` → `io.onde.store.internal.segment`
  - `NativeProofGeneratorTest`: `io.onde.store.witness` → `io.onde.store.internal.witness`

## Verification record

- `mvn -pl store-server -am compile` → BUILD SUCCESS
- `mvn -pl store-server -am test` → 270 / 270 (BUILD SUCCESS)
- `cd onde-cli && mvn test` → 21 / 21 (BUILD SUCCESS)
- `cd onde-sdk-java-pro && mvn test` → 27 / 27 (BUILD SUCCESS)
- `git grep -l "io.onde.store.internal" -- '*.java'` across `onde-cli`, `onde-sdk-java-pro`,
  `onde-witness`, `onde-adapters`, `onde-connect`, `onde-contracts` → no matches (no external
  consumer reaches into internal packages)

## License-boundary verification (Signal A re-check)

```bash
$ cd onde-sdk-java && git grep -h "^import io.onde.store" src/
(no results)
```

`onde-sdk-java-core` (Apache 2.0) has zero compile-time dependencies on `io.onde.store.*` —
including the new `internal.*` subtree. License boundary remains clean.

## Out of scope (reconfirmed)

- `ArchUnit` / `jdeps` enforcement to fail builds on imports of `io.onde.store.internal.*` from
  outside the package — separate prompt, not load-bearing for `0.1.0`.
- The same exercise for `onde-witness` or other modules — focused on Store; other modules can
  follow the same pattern when needed.
- Refactoring or simplifying the public API beyond the four narrow-interface refactors enumerated
  above (which were Gate 1.5-authorized).
