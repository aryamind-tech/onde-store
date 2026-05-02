# Onde Store

The producer-owned verifiable event store server. The commercial backbone
of the Onde ecosystem.

## Status

v1 launch. Commercial — BUSL 1.1 licensed (LICENSE.txt to be added during
publication).

## Standalone operation

This module works alone. Build and run tests with the Apache 2.0 sister
modules available locally:

```
cd ../onde-protocol && mvn install
cd ../onde-verify   && mvn install
cd ../onde-store    && mvn clean verify
```

The store does not require Onde Witness, Onde Connect, or Onde Contracts.
Other commercial modules can integrate with the store but the store
does not depend on them.

## What this module does

Onde Store is the producer-owned verifiable event store. The full system
described in spec v2.3 sections T1 through T34. Native Mode ingestion via
OndeProducer SDK. Maximum guarantees per spec §"Guarantee Scope":

- Cryptographic chain integrity (HashComputer preimage from onde-protocol)
- Sync replication with active set
- Multi-backup coordination with fencing
- Operational guards (DiskSpaceGuard, NodeHealthState, PrimarySelfCheck)
- Causal ordering, exactly-once aggregation
- Internal sharding for throughput
- Schema registry with semantic tags
- Producer lifecycle management
- Segment Merkle tree (SegmentMerkleTree wrapping onde-verify's MerkleTree)

## What this module does NOT do

- Verify .owp files (use onde-verify, open source)
- Generate proofs from external Kafka/Postgres/etc. (use onde-witness)
- Cross-org event exchange (use onde-connect)
- Execute contracts (use onde-contracts)

## Module relationships

- onde-protocol (Apache 2.0) — dependency for protocol types and
  HashComputer (the canonical preimage layout)
- onde-verify (Apache 2.0) — dependency for ChainVerifier,
  SignatureVerifier, MerkleTree
- **onde-store (this repo, BUSL)** — commercial server
- Other commercial modules can integrate but are not required

## Build

```
mvn clean verify
```

Requires JDK 21 and Maven 3.9+.
