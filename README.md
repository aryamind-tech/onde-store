> ⚠️ **DECOMMISSIONED 2026-05-15.** Onde was retired as a product line; its
> architectural ideas and byte-identity cross-implementation harness were
> carried forward into [CarveTrace](https://github.com/aryamind-tech/carvetrace).
> This repo is preserved read-only for git-archaeology. No new work.

# Onde Store

Native verifiable event store with strong guarantees: cryptographic chain integrity, sync
replication with fencing, exactly-once aggregation, causal ordering, and provable
read-your-writes. The greenfield-build product of the Onde commercial layer — your event
infrastructure with cryptographically defensible, tamper-evident integrity built in.

Use Store when "we can prove what our records said at the time" is a core architectural
requirement, not an audit-time bolt-on. Investigation, dispute resolution, regulator
handoffs, and partner-integrity claims all run off the same chain-hashed, signed history.

## What this is

Onde Store is the full Native Mode deployment. Applications integrate via the Onde SDK and
write events directly to Store. Events are chain-hashed, signed, replicated, and queryable.
Generate verifiable `.owp` files for any time range with the `onde witness` CLI subcommand.

This is the upsell from Onde Witness. Witness adds verification to your existing event
infrastructure; Store **is** your event infrastructure with verification built in.

## When to choose Store over Witness

| Choose Store if...                                                       | Choose Witness if...                                                  |
|--------------------------------------------------------------------------|-----------------------------------------------------------------------|
| You're building greenfield and can integrate via SDK directly            | You're augmenting existing Kafka or similar                          |
| You need strong durability guarantees (sync replication, fencing)        | Soft durability of your existing system is good enough                |
| You want exactly-once aggregation across multiple producers              | Per-event proof is the goal; aggregation is downstream                |
| Native verifiable storage matters more than augmentation                 | Replacing event infrastructure is not on the table                    |
| Causal ordering / lineage is a hard requirement                          | Tamper evidence on a flat event stream is the requirement             |

## Status

- **Version**: `0.1.0-SNAPSHOT` (commercial layer ships post-validation-gate per
  [`STRATEGY_DECISIONS.md`](https://github.com/aryamind-tech/onde/blob/main/STRATEGY_DECISIONS.md))
- **License**: Proprietary commercial. Source available to paying customers under NDA.
- **Distribution**: private direct delivery (private container registry / signed tar).
  No public Docker Hub, no Maven Central.
- **Deployment**: 3-node cluster (single region for v1; multi-region post-MVP)
- **Integration**: Onde SDK Java (Python/Go SDKs post-MVP, customer-driven)
- **Coordinates** (for the implementation, not redistribution):
  `io.onde:store-server:0.1.0-SNAPSHOT`. The repo also publishes a parent POM
  (`io.onde:onde-store-parent`).

## External time anchoring is default-enabled

Per F-17 closure (D50.7-D50.12), Store enables external RFC 3161 time anchoring by default
on first start, using bundled FreeTSA + DigiCert TSAs as defaults. Operators see a stderr
notice on first start indicating the bundled defaults are active. Production deployments
MUST configure their contracted TSA via `timeAnchoring.tsaUrl` in `store.yaml` before
going live — bundled defaults are best-effort placeholders, not service-level commitments.
TSA-selection guidance lives in the operations playbook §10.4.

## Pilots

Pilot/initial license is €50-100K for a focused engagement that delivers a working
3-node cluster integrated with one customer producer. Conversion to multi-year is typically
€100K+/year. Contact `pilots@aryamind.ma` to start a discovery conversation.

## Documentation

- [`docs/deployment.md`](docs/deployment.md) — end-to-end deployment guide for customer
  engineers (per prompt 08.02 / 11)
- [`docs/operations.md`](docs/operations.md) — day-2 operations runbook (incidents,
  restarts, rebuilds; per prompt 08.03 / 12)
- [`docs/observability/`](docs/observability) — metrics, logs, traces, dashboards (per
  prompt 08.04 / 13)
- [`docs/pkcs11-setup.md`](docs/pkcs11-setup.md) — hardware-backed signing setup (D52)
- [`docs/delivery-package/`](docs/delivery-package) — private direct-delivery package layout
  for paying customers
- The [Onde meta-repo](https://github.com/aryamind-tech/onde) hosts the technical
  specification (`docs/onde_technical_spec_v2.3.docx`) and the architecture overview

## License

Proprietary commercial license — see LICENSE.txt (under finalisation per prompt 09.03).

---

## For module maintainers

### Build

```bash
( cd ../onde-protocol         && mvn -DskipTests install )
( cd ../onde-verify           && mvn -DskipTests install )
( cd ../onde-sdk-java         && mvn -DskipTests install )
( cd .                        && mvn clean verify )
```

Requires JDK 21 and Maven 3.9+. The Apache 2.0 sister modules (`onde-protocol`,
`onde-verify`, `onde-sdk-java-core`) must be installed locally first.

### What this module ships

The full system described in spec v2.3 sections T1–T34. Native Mode ingestion via the
`@OndeProducer` SDK contract:

- Cryptographic chain integrity (`HashComputer` preimage from `onde-protocol`)
- Sync replication with active set
- Multi-backup coordination with fencing
- Operational guards (`DiskSpaceGuard`, `NodeHealthState`, `PrimarySelfCheck`)
- Causal ordering, exactly-once aggregation
- Internal sharding for throughput
- Schema registry with semantic tags
- Producer lifecycle management
- Segment Merkle tree (`SegmentMerkleTree` wrapping `onde-verify`'s `MerkleTree`)

### Module relationships

- `ma.aryamind.onde:onde-protocol` (Apache 2.0) — protocol types + `HashComputer`
- `ma.aryamind.onde:onde-verify` (Apache 2.0) — `ChainVerifier`, `SignatureVerifier`,
  `MerkleTree`
- `ma.aryamind.onde:onde-sdk-java-core` (Apache 2.0) — `EventSigner` (consumed by
  `ProducerContext` and `NodeIdentity`; Apache primitive moved here in 07.06.2)
- `io.onde:store-server` (this repo, proprietary) — server jar
- Onde Witness, Onde CLI, Onde adapters integrate with Store but are not required to build it

The store does not depend on Onde Witness, Onde Connect, or Onde Contracts.

## Public API stability

Types in `io.onde.store.*` (excluding `io.onde.store.internal.*`) form the public API and
follow semantic versioning per [`../onde/docs/VERSIONING.md`](../onde/docs/VERSIONING.md).
Backward-compatible changes within a minor version (`0.x.y → 0.x.z`); potentially breaking
changes only at minor version boundaries (`0.x.y → 0.y.0`).

Types under `io.onde.store.internal.*` are implementation details and may change in any
release without notice. Customer code MUST NOT import from `io.onde.store.internal.*`.

The full classification, including signal-by-signal rationale per type, is at
[`docs/api-classification-FINAL.md`](docs/api-classification-FINAL.md). Resolved D41 in
[`../onde/docs/SPEC_DECISIONS.md`](../onde/docs/SPEC_DECISIONS.md); resolved Finding #11
in [`../onde/docs/findings.md`](../onde/docs/findings.md); driven by prompt PO.03 on
2026-05-08.
