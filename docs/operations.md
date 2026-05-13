# Onde Store Operations Runbook

Day-2 operations procedures for Onde Store at v0.1.0: backup, restore, upgrade, node
replacement, key rotation, and incident response. Written against the real surface area
of the `0.1.0` binary — no fictional CLIs, no endpoints that don't exist.

## Audience

On-call engineers and ops staff responsible for running Onde Store in production. Assumes
familiarity with the [Deployment Guide](deployment.md); read that first if you have not
deployed Onde Store before.

## Conventions

- ⚠️ marks **irreversible actions** — data loss possible if the procedure is interrupted
  or applied to the wrong target. Re-read before running.
- 🔒 marks **security-sensitive procedures** — key handling, identity changes,
  trust-store edits.
- ⏱️ marks **time-sensitive procedures** — replication-affecting changes that disrupt
  cluster availability briefly. Schedule a window.

## v0.1.0 surface — what's actually there

So you don't waste time looking for things that aren't shipped:

| Area                                | What exists                                                              | What does NOT exist (yet) |
|-------------------------------------|--------------------------------------------------------------------------|---------------------------|
| Configuration                       | CLI flags + env vars consumed by `OndeNodeMain`                          | YAML loader; runtime reload |
| Admin endpoints                     | gRPC port `7000` (client + replication)                                  | HTTP `/cluster-status`, `/cluster/remove-node`, `/livez`, `/readyz` |
| Metrics                             | In-process Micrometer `SimpleMeterRegistry` (`OndeNodeServer.meterRegistry()`) | Prometheus HTTP scrape endpoint on `:9090` |
| Backup tooling                      | Filesystem copy of the data directory while the node is stopped          | `rocksdb-checkpoint` CLI; online incremental snapshot |
| Key rotation                        | Manual key-file swap + restart; TOFC re-establishes peer trust           | `onde rotate-node-key` CLI; automated rotation hook |
| Cluster member removal              | Stop the failed process; the active-set manager fences it via the failure detector | Admin API to forcibly evict a node |
| TLS lifecycle                       | Self-signed per-node cert + Trust-On-First-Connect (D46)                 | External PKI integration; cert expiry to manage |

Anything described as *post-v0.1.0* below is a forward reference; do not depend on it
today.

## Tooling you should have on every node

- `jcmd`, `jstack`, `jstat` from the JDK 21 distribution — the binary runs on
  `eclipse-temurin:21-jre-jammy` in containers, but `jcmd` is in the `21-jdk` image; mount
  a sidecar or `kubectl debug` to attach. JCmd is how you read the in-process metrics
  registry without an HTTP scrape endpoint at v0.1.0.
- `nc`, `openssl`, `tar`, `gzip`, `du`, `df`, `iostat`, `chronyc`.
- Cluster-wide `kubectl` (or `docker compose`, or `systemctl`) access for the deployment
  path you chose in the [deployment guide](deployment.md).
- Read access to the deployment repo so you can roll image-tag changes through your
  release pipeline.

---

## 1. Backup

### What gets backed up

Everything under the node's `--data-dir` (default `/var/onde`). Real subdirectories
(verified against `ProducerContext`, `OndeNodeServer`, `NodeCertManager`,
`NodeTrustLog`, `ShardManager`):

| Path under `<dataDir>`         | Contents                                                                                    |
|--------------------------------|---------------------------------------------------------------------------------------------|
| `segments/`                    | Per-shard append-only segment files (`.ondelog`)                                            |
| `cas/`                         | RocksDB column families: `cf_heads`, `cf_dedup`, `cf_segments`, `cf_merkle_nodes`, `cf_segment_meta`, `cf_degradation`, `cf_active_set_meta`, `cf_schemas`, `cf_consumer_state` |
| `schemas/`                     | On-disk schema event store (D26)                                                            |
| `tags/`                        | Tag index store                                                                             |
| `compromise/`                  | Key-compromise registry (D33)                                                               |
| `keys/`                        | Self-signed node X.509 cert + matching private key (D46.1) — see 🔒 below                   |
| `node-trust/`                  | TOFC trust log (D46.3)                                                                      |
| `shard-<N>/`                   | Per-shard sub-state (when sharding is on)                                                   |
| `migration-staging/`           | Schema-migration staging area; transient; safe to skip                                      |

🔒 The node's signing key under `<dataDir>/keys/` is sensitive material. If you back the
data directory up as a single tarball, encrypt it at rest. Better: back the key
directory up to a separate, more tightly-controlled location (KMS-encrypted bucket,
HSM-export, sealed envelope) and restore it independently.

### What does NOT get backed up

- The customer license JWT (`STORE_LICENSE_KEY`) — re-supplied via env var on restart.
- Logs — they live in your aggregator (stdout → `kubectl logs` / `journalctl` / Docker
  log driver).
- The mTLS trust log under `node-trust/` *can* be omitted if you want TOFC to
  re-establish trust on rebuild — see §5.

### Backup procedure (offline, recommended at v0.1.0)

⚠️ At v0.1.0 there is **no online checkpoint CLI**. The supported backup is a
filesystem copy taken while the node process is stopped. The cluster tolerates one node
being offline (it will fence the absent node and continue serving writes from the other
two), so this is run one node at a time without disrupting availability.

⏱️ Run on **one node at a time**, never on more than one simultaneously, and verify
cluster recovery between nodes (steps 6-7).

```bash
NODE=store-1                                     # node identity (per your deployment)
DATA_DIR=/var/onde                                # --data-dir on this node
BACKUP_DIR=/var/onde-backups                     # on a separate volume
TS=$(date -u +%Y%m%d-%H%M%S)

# 1. Stop the node gracefully so the WAL flushes and segments fsync
#    Kubernetes:
kubectl -n onde delete pod onde-store-0          # adjust ordinal for the node you target
#    Docker Compose:
docker compose -f deploy/docker-compose.yml stop onde-store-1
#    systemd:
sudo systemctl stop onde-store.service

# 2. Wait for the process to exit cleanly (graceful shutdown is bounded by
#    OndeNodeServer.DEFAULT_SHUTDOWN_TIMEOUT = 5 seconds; allow 30s margin).

# 3. Tar the data directory in place. Skip migration-staging (transient).
sudo tar --exclude='migration-staging/*' \
         -czf "${BACKUP_DIR}/onde-${NODE}-${TS}.tar.gz" \
         -C "$(dirname "$DATA_DIR")" "$(basename "$DATA_DIR")"

# 4. Copy the tarball off-host (S3, NFS, your backup vault).
aws s3 cp "${BACKUP_DIR}/onde-${NODE}-${TS}.tar.gz" \
          "s3://customer-onde-backups/$(date -u +%Y/%m/%d)/"

# 5. Restart the node so it rejoins the active set.
#    Kubernetes — the StatefulSet/Deployment recreates the pod automatically after step 1.
#    Docker / systemd:
docker compose -f deploy/docker-compose.yml start onde-store-1
sudo systemctl start onde-store.service

# 6. Watch the node rejoin (logs):
kubectl -n onde logs -l app.kubernetes.io/instance=onde-store --tail=50 | \
  grep -E "license verified|listening on|active_set"

# 7. Verify cluster health before backing up the next node (see §13).
```

> **Why offline?** RocksDB's online `Checkpoint` API exists, but no CLI wrapper ships
> with `0.1.0`. Filesystem copy of an open RocksDB directory is *not* safe — segment
> files written by `SegmentManager` are append-only and survive snapshotting, but the
> RocksDB SST/MANIFEST files under `cas/` are not consistent without a flushed
> checkpoint. Stop the process to avoid the risk.

### Recommended schedule

- **Daily** node-by-node backup, rotated through the cluster (so each node is offline ~5
  minutes per day on a small dataset).
- **Pre-upgrade** snapshot — always, before the first node in a rolling upgrade. See §3.
- **Off-host retention**: 30 days minimum, longer if your compliance regime requires it.
  The data directory grows roughly linearly with retained event volume; size your
  storage accordingly.

### Verification

After every backup, verify the tarball is readable and contains the expected
top-level structure:

```bash
tar tzf onde-${NODE}-${TS}.tar.gz | head -30
# Expect entries under:
#   onde/segments/
#   onde/cas/  (with CURRENT, MANIFEST-*, *.sst, *.log, OPTIONS-*)
#   onde/keys/
#   onde/node-trust/
```

Once a quarter (or on each new release): do a **full restore test** on a separate host
following §2. A backup that has never been restored is not a backup — it is a hopeful
guess about the future.

---

## 2. Restore from backup

⚠️ This procedure replaces a node's state with a backup. The node being restored will
**lose any state newer than the backup** until replication catches it back up from peers.

### When to restore

- Disk failure on a node (the volume is gone or unreadable).
- Corrupted RocksDB state (the node refuses to start with `RocksDBException` in the
  logs).
- Reverting a botched upgrade (see §3 — the per-node rollback path is restore from the
  pre-upgrade snapshot).

### When NOT to restore

- Cluster split-brain → use §11 (Network partition) — restore makes it worse.
- Replication lag → let replication catch up; restore is for data **loss**, not lag.
- A single bad event → events are immutable on a chain; per-event surgery is not
  supported. The compromise registry (D33) is the supported tool for repudiating
  individual writes.

### Procedure

```bash
NODE=store-1
DATA_DIR=/var/onde
BACKUP_TARBALL=onde-store-1-20260509-030000.tar.gz

# 1. Stop the affected node (skip if the disk failure already killed it).
kubectl -n onde delete pod onde-store-0
# OR
docker compose -f deploy/docker-compose.yml stop onde-store-1
# OR
sudo systemctl stop onde-store.service

# 2. ⚠️ Wipe the data directory. Verify the path before running rm -rf.
sudo rm -rf "${DATA_DIR}"
sudo install -d -o onde -g onde "${DATA_DIR}"

# 3. Restore from backup. The tarball expands a single top-level directory
#    (the basename of the original DATA_DIR).
aws s3 cp "s3://customer-onde-backups/2026/05/09/${BACKUP_TARBALL}" - | \
  sudo tar -xzf - -C "$(dirname "${DATA_DIR}")"

sudo chown -R onde:onde "${DATA_DIR}"

# 4. Re-supply the license key + key passphrase (env vars; not in the tarball).
#    Kubernetes — the secret is already mounted; no action needed.
#    systemd — verify /etc/onde-store/onde-store.env is intact.

# 5. Restart the node.
docker compose -f deploy/docker-compose.yml start onde-store-1
# OR
sudo systemctl start onde-store.service

# 6. Watch the node rejoin (see §13 for the metrics check).
journalctl -u onde-store.service -n 100 -f
# Expect: "[license] verified", "listening on :7000", and active-set joining lines.
```

### Post-restore verification

- The restored node's `onde_node_health_mode` returns to `0` (healthy).
- `onde_cluster_active_set_size` on every node is back to `3`.
- `onde_cluster_fenced_nodes_count` is `0`.
- A test write via the SDK (Phase 7 §4 of the deployment guide) succeeds.
- Replication catches up within minutes for a small backlog; up to hours for a large
  one. Use `onde_replication_in_flight_count` and `onde_replication_phi` as the
  catch-up signal — at v0.1.0 there is no first-class `replication_lag_seconds` metric
  (see [metrics.md "Anticipated but not yet implemented"](observability/metrics.md#anticipated-but-not-yet-implemented)).

---

## 3. Version upgrade (rolling)

⏱️ Onde Store supports rolling upgrades for minor and patch versions (`0.1.x → 0.1.y`,
and `0.x → 0.y` if release notes flag the version as compatible). Major-version
upgrades may require additional steps documented per-version in the release notes.

### Pre-upgrade checklist

- [ ] Read the release notes for breaking changes and per-version migration steps.
- [ ] Take a fresh per-node backup (§1) on every node — non-negotiable.
- [ ] Verify the cluster is healthy before starting (§13).
- [ ] Confirm your rollback path: image tag of the previous version is still pullable
      from your private registry.
- [ ] Schedule a maintenance window if your customer SLAs require notice. The cluster
      stays available throughout, but each node is offline ~30-60 seconds during its
      restart.

### Procedure

1. Update the image tag on each deployment path:

   ```bash
   # Kubernetes (Helm)
   helm upgrade onde-store deploy/helm/onde-store \
     --namespace onde \
     --reuse-values \
     --set image.tag=0.1.1

   # Or directly:
   kubectl -n onde set image deployment/onde-store \
     onde-store=<your-private-registry>/aryamind/onde-store:0.1.1

   # Docker Compose — edit deploy/docker-compose.yml `image:` field, then:
   docker compose -f deploy/docker-compose.yml pull
   docker compose -f deploy/docker-compose.yml up -d --no-deps onde-store-1   # one at a time

   # systemd — install the new JAR alongside the old, update the unit's ExecStart, then:
   sudo systemctl daemon-reload
   sudo systemctl restart onde-store.service                                  # one host at a time
   ```

2. **Roll one node at a time.** Wait for the restarted node to rejoin (`onde_cluster_active_set_size == 3`,
   `onde_node_health_mode == 0` on the restarted node) before touching the next one. The
   rollout pauses if any node fails its readiness signal.

3. After all nodes have been upgraded, run an end-to-end test against the cluster:

   - Write a test event via the SDK to one of the nodes.
   - Confirm `send()` returns the event hash within the SDK's default timeout.
   - Read the same event back from a different node.
   - Confirm signature verification succeeds on read.

### Rollback

⚠️ Rollback is safe for minor/patch versions provided the new version did not run
schema migrations. The release notes for any version that ships migrations will say so
explicitly; assume migrations are forward-only unless the notes promise otherwise.

```bash
# Kubernetes
helm upgrade onde-store deploy/helm/onde-store \
  --namespace onde --reuse-values --set image.tag=0.1.0

# Docker / systemd — point image / JAR back to the previous version, restart node-by-node.
```

If rollback fails (the older binary refuses to read state written by the newer one):
stop the cluster, restore each node from the pre-upgrade backup (§2), then restart.

---

## 3.5. Primary node recovery

⏱️ Use this section when the current primary crashes and you need to
understand what happens next.

### What happens automatically

Onde's cluster failover is etcd-driven. When the primary stops sending
heartbeats:

1. The phi-accrual failure detector on each backup trips (configurable;
   default ~5s).
2. Backups race to acquire primary ownership via etcd CAS on the
   generation counter. Exactly one wins.
3. The winning backup installs the lifecycle-event emitter (F-8
   sequencing — emitter BEFORE the `promoted=true` flag flip) and
   starts accepting client writes.
4. Producer SDK reconnects to the new primary on its next write
   attempt; in-process SDK callers see no break because the
   `ProducerContext` is local.

This happens in under 5s on a healthy cluster and does NOT require
operator action.

### What does NOT happen automatically

**The crashed node's role state is in-memory only.** When the crashed
process restarts (orchestrator brings it back, you `systemctl start`
it, etc.), it rejoins as a **follower** regardless of whether it was
the primary before the crash. etcd is the authoritative source of
cluster role; the rejoining process consults etcd at startup and
defers to whoever owns the current generation.

This is by design. Persisting `promoted` state locally would introduce
a second source of truth that has to reconcile with etcd on every
restart — adding complexity for no operational gain. etcd CAS is
already authoritative; the in-memory `promoted` flag mirrors etcd
state, not the other way around.

### Should you re-promote the recovered node?

Usually no. The cluster has already picked a new primary; the recovered
node is performing replication work as a follower without operator
intervention. Forcing primary ownership back to the recovered node
requires a manual step and provides no correctness or performance
benefit. Let the cluster decide.

If you do need to force re-promotion for some operational reason (e.g.
returning to a preferred primary host after maintenance), the path is
to stop the current primary; the recovered node then races etcd CAS
with the third node and may win the next promotion.

### When does the operator need to act?

- All 3 nodes crash (total cluster loss) → §14 below.
- Cluster fails to elect a new primary within 30s → §11 (Network
  partition / split-brain) — usually indicates a partitioned etcd or
  a quorum-breaking peer outage, not a Onde defect.
- Producer reports persistent `WriteUnavailableException` → primary
  may be elected but unhealthy; check §13 health endpoints on the
  new primary.

---

## 4. Replacing a failed node

⏱️ Use this procedure when a node's hardware fails or it must be permanently replaced.
For *temporary* node downtime — a kernel reboot, a quick hardware swap that preserves
the disk — just let the node restart in place; replication catches it up automatically.

### When to replace

- Permanent hardware failure where the disk is unrecoverable.
- Security compromise — the host or its key material may be tainted.
- Cluster topology change (moving the node to a different host or AZ).

### Procedure

⚠️ At v0.1.0 there is **no admin API to forcibly evict a node from the cluster**. The
active-set manager fences the failed node automatically once the failure detector
trips (`onde_replication_phi` for the dead peer climbs above the threshold). You do not
need to "remove" the dead node manually; you replace it.

1. Confirm the failed node is genuinely down and stays down. Stop the orchestrator from
   restarting it on the same host:

   ```bash
   kubectl -n onde scale deployment/onde-store --replicas=2          # temporarily
   # OR
   docker compose -f deploy/docker-compose.yml rm -sf onde-store-2
   # OR
   sudo systemctl stop onde-store.service && sudo systemctl disable onde-store.service
   ```

2. Verify the surviving cluster is operating with N-1 nodes (§13). Writes must
   continue to succeed on the surviving two.

3. Provision the replacement host (new VM, new pod, new bare metal). Reuse the
   `--node-id` of the dead node only if you've also wiped its identity; otherwise pick
   a fresh `node-id` like `store-2-replacement`. Reusing an identity with a *different*
   key fingerprint will cause TOFC to refuse the connection until you clear stale trust
   entries on peers (step 6).

4. 🔒 **Generate fresh node identity material on the replacement.** Do **not** copy
   `<dataDir>/keys/` from the failed node — even if the disk is intact, treat the key
   as compromised.

   - **File-backed identity (default):** delete `<dataDir>/keys/node.crt` and
     `<dataDir>/keys/node.key.*` if present, and let `NodeIdentity.loadOrCreate` and
     `NodeCertManager` regenerate them on first boot. Set `ONDE_KEY_PASSPHRASE` in the
     environment first.
   - **PKCS#11 identity:** provision a fresh key on the HSM (`pkcs11-tool --keypairgen
     --label onde-node-key-replacement ...`), update `--pkcs11-alias` accordingly, and
     follow [`pkcs11-setup.md`](pkcs11-setup.md).

5. Deploy the replacement with the same `--data-dir` semantics as the failed node, the
   same `STORE_LICENSE_KEY`, and a unique `--node-id`. The node will:

   - Start with an empty data directory.
   - Generate its own self-signed cert on first boot.
   - Connect to the cluster via the configured peer endpoints.
   - Trust the existing peers via TOFC on first contact.
   - Stream-replicate all retained events from peers.

6. **On every surviving peer**, if you reused the dead node's `--node-id` with a fresh
   key fingerprint, the existing entry in `<dataDir>/node-trust/` will reject the new
   cert. Stop the surviving peer briefly and remove the stale trust entry:

   ```bash
   sudo systemctl stop onde-store.service
   sudo rm -f /var/onde/node-trust/<dead-node-fingerprint>.json
   sudo systemctl start onde-store.service
   ```

   Repeat per surviving peer. The new cert will then be TOFC'd on the next handshake.
   This is also the resolution for incident §10 (mTLS handshake failure).

7. Watch replication catch up. Logs on the new node will show segment streaming;
   `onde_replication_in_flight_count` peaks during catch-up and drops to a low
   steady-state value once converged.

> **Why no `cluster/remove-node` API?** The fencing protocol (D6, D17) makes a
> permanent membership-change RPC unnecessary at v0.1.0 — the active-set manager
> derives membership from heartbeats and the failure detector. A first-class admin
> endpoint to *promote* a node from "fenced" to "removed" lands once the operator
> needs it for compliance reasons.

---

## 5. 🔒 Key rotation

Per security best practice, signing keys should rotate periodically — annually for
production, more frequently if compliance requires (PCI, FIPS, customer mandate).

### What "rotation" means at v0.1.0

There are two distinct keys per node and they rotate differently:

| Key                               | Where it lives                                  | Rotation surface |
|-----------------------------------|-------------------------------------------------|------------------|
| **Node signing key** (ECDSA P-256) | `<dataDir>/keys/node.key` (or PKCS#11 alias)    | Manual: stop node, generate new key, restart, peers re-TOFC |
| **mTLS X.509 cert** (self-signed) | `<dataDir>/keys/node.crt`                       | Auto-regenerated when missing on boot; TOFC validates the new cert on first use |

⚠️ At v0.1.0 there is **no `onde rotate-node-key` CLI**. Rotation is a manual file-swap
followed by a node restart, performed one node at a time so the cluster stays available.
A first-class CLI / admin endpoint lands in a future release.

### Pre-rotation checklist

- [ ] Schedule a maintenance window. Each node is offline ~30-60 seconds during its
      restart, and surviving peers will re-TOFC the new key.
- [ ] Verify the cluster is healthy before starting (§13).
- [ ] Take a fresh backup of `<dataDir>/keys/` on every node — keep the **old** key
      archived for the grace period (90 days typical) so historical events whose
      signatures use it can still be verified.
- [ ] Decide on the grace strategy: continue trusting the old key (for verification of
      events it signed) until all such events have aged past your retention window,
      then prune the trust entry from peers.

### Procedure (file-backed identity)

⏱️ Run on **one node at a time**. Wait for the cluster to converge before moving on.

```bash
NODE=store-1
DATA_DIR=/var/onde

# 1. Stop the node.
sudo systemctl stop onde-store.service

# 2. Archive the old key. KEEP IT — the grace period is what lets verifiers
#    confirm events it signed.
sudo install -d -o onde -g onde "${DATA_DIR}/keys/archive/$(date -u +%Y%m%d)"
sudo mv "${DATA_DIR}/keys/node.key"     \
        "${DATA_DIR}/keys/node.key.pub" \
        "${DATA_DIR}/keys/node.crt"     \
        "${DATA_DIR}/keys/archive/$(date -u +%Y%m%d)/"

# 3. Restart. NodeIdentity.loadOrCreate generates a fresh key under the same
#    --key-file path; NodeCertManager generates a fresh self-signed cert.
ONDE_KEY_PASSPHRASE='<new-or-existing-passphrase>' \
  sudo --preserve-env=ONDE_KEY_PASSPHRASE systemctl start onde-store.service

# 4. Confirm the new key fingerprint in the startup log.
journalctl -u onde-store.service -n 50 | grep -i fingerprint

# 5. On every surviving peer, the new cert will be rejected by the existing
#    trust entry for this node-id. Remove the stale entry per §4 step 6:
sudo rm -f /var/onde/node-trust/<old-fingerprint>.json
sudo systemctl restart onde-store.service

# 6. Verify peer reconnect — onde_cluster_active_set_size returns to 3 within
#    a few seconds.
```

### Procedure (PKCS#11 identity)

The HSM holds the key, so the rotation is the HSM-side `keypairgen` workflow:

1. Stop the node.
2. Use `pkcs11-tool` (or your vendor's equivalent) to generate a new keypair on the
   token under a new `CKA_LABEL` (e.g. `onde-node-key-2026-q2`).
3. Restart the node with `--pkcs11-alias=<new-label>`. The old keypair stays on the
   token for archive-verification purposes; revoke it via `pkcs11-tool --delete-object`
   only after the grace period.
4. Repeat steps 5-6 from the file-backed procedure to re-TOFC the new cert on peers.

See [`pkcs11-setup.md`](pkcs11-setup.md) for the full HSM lifecycle reference.

### mTLS cert rotation (TOFC)

Because mTLS at v0.1.0 uses Trust-On-First-Connect against self-signed per-node certs
(D46, no external CA), there is **no certificate-expiration calendar to manage**. The
cert lifetime is set by `NodeCertManager` at boot; if you ever want to force a new cert
without rotating the underlying signing key, delete `<dataDir>/keys/node.crt` and
restart — the manager will regenerate. Peers must then re-TOFC as in §4 step 6.

> **Why TOFC and not external PKI?** D46 chose TOFC to ship a working mTLS surface at
> v0.1.0 without requiring customers to bring their own CA. External-PKI integration
> (so a corporate CA-issued cert is accepted) is post-v0.1.0; bring it up with support
> if you need it.

---

## 6. Incident — high replication lag

| Aspect | Details |
|---|---|
| **Symptoms** | `onde_replication_in_flight_count` > 0 sustained on the leader; `onde_replication_phi` for one peer trends up; SDK clients report write timeouts |
| **Likely causes** | (a) network latency between nodes; (b) slow disk on the lagging node; (c) heavy compaction load on the lagging node; (d) GC pauses on the lagging node |
| **Diagnostic steps** | (a) `ping -c 100 <lagging-node>` from peers — p99 should be < 5 ms; (b) `iostat -xm 5` on the node — `await` should be < 5 ms for SSD; (c) `jcmd <pid> GC.run_finalization` and `jstat -gcutil <pid> 1s` to inspect GC behaviour; (d) attach `jcmd <pid> Thread.print` and look for blocked threads on RocksDB ops |
| **Resolution** | Network: investigate NIC, switch, or noisy neighbour. Disk: check for failing drive (`smartctl -a /dev/sdX`); migrate the node's volume to fresh storage. GC: raise heap (`-Xmx`); switch GC if the workload demands it. The lagging node will catch up automatically once the bottleneck clears |
| **Prevention** | Capacity-plan disk IOPS and inter-node latency before adding workload. Alert on `onde_replication_phi > 5` sustained for 30s |

> **Note on lag metrics:** `onde_replication_lag_seconds` does not exist at v0.1.0 (see
> [metrics.md "Anticipated but not yet implemented"](observability/metrics.md#anticipated-but-not-yet-implemented)).
> Use `onde_replication_in_flight_count` together with `onde_replication_phi` per peer
> as the proxy.

---

## 7. Incident — cluster won't form

| Aspect | Details |
|---|---|
| **Symptoms** | New deployment fails to converge; `onde_cluster_active_set_size` stays at 1 on each node; logs show repeated peer-connection retries |
| **Likely causes** | (a) port `7000/tcp` blocked between nodes; (b) license key mismatch / missing on one node (process exits with code 2); (c) clock skew beyond the HLC's tolerance; (d) `--node-id` collision (two nodes booting with the same ID) |
| **Diagnostic steps** | (a) `nc -vz <peer> 7000` from each node; (b) `journalctl -u onde-store.service -n 50 \| grep -E 'license\|FATAL'` on every node — every node must log `[license] verified`; (c) `chronyc tracking` — offset should be < 100 ms across all nodes; (d) inspect the `[onde] node <id> listening on` startup line — IDs must be unique |
| **Resolution** | (a) open the port in your security group / firewall; (b) re-issue the license key from `support@onde.io`, populate `STORE_LICENSE_KEY` on the failing node; (c) fix NTP / chrony, restart the node; (d) update `--node-id` (env var `ONDE_STORE_NODE_ID`) to a unique value, restart |
| **Prevention** | Pre-deployment connectivity check (`nc -vz` mesh between all nodes); pin the license-key Kubernetes Secret as a release artifact so all pods read the same value; mandate NTP at host-provisioning time |

---

## 8. Incident — RocksDB compaction stalling

| Aspect | Details |
|---|---|
| **Symptoms** | Writes time out; CPU pegged on one node's RocksDB compaction threads; `iostat` shows sustained 100% disk util |
| **Likely causes** | Disk near full (compaction needs ~2× headroom); under-provisioned disk IOPS; pathological key distribution causing repeated rewrite of the same SSTs |
| **Diagnostic steps** | `df -h <dataDir>`; `du -sh <dataDir>/cas` (the RocksDB store); inspect `<dataDir>/cas/LOG` for compaction stalls (`Stalling writes because of estimated pending compaction bytes`); `lsof -p <pid> \| wc -l` |
| **Resolution** | (a) Free disk — see §9; (b) raise OS file-descriptor limit (`ulimit -n` ≥ 65536); (c) move `<dataDir>` to higher-IOPS storage (NVMe). Compaction tuning (block cache size, level multipliers) is a code-level override at v0.1.0 — wait for the YAML loader, or contact support |
| **Prevention** | Monitor `onde_disk_usage_ratio` < 0.8; provision SSD/NVMe for `<dataDir>` |

---

## 9. Incident — disk filling up

| Aspect | Details |
|---|---|
| **Symptoms** | `onde_disk_usage_ratio > 0.9` (`onde_disk_status == 1`, WARNING); writes start refusing once `>0.99` (`onde_disk_status == 2`, BLOCKED — DiskSpaceGuard throws `DiskFullException` per `health/DiskSpaceGuard.java`) |
| **Likely causes** | (a) retained event volume exceeded the planned capacity; (b) backup tarballs left under `<dataDir>` after a copy-off failed; (c) RocksDB SSTs not compacted (see §8); (d) log files inside the container if `stdout` is being persisted to disk |
| **Diagnostic steps** | `du -sh <dataDir>/*` — segments, cas, schemas typically dominate; `find <dataDir> -name '*.tar.gz'` to spot stranded backups; `df -h <dataDir>` |
| **Resolution** | (a) Expand the persistent volume (Kubernetes: `kubectl patch pvc onde-store-data-onde-store-0 --patch '{"spec":{"resources":{"requests":{"storage":"200Gi"}}}}'`; AWS: extend the EBS volume + `growpart` + `resize2fs`); (b) remove stranded backup files; (c) for ongoing retention pressure, add more nodes / shards (post-v0.1.0 dynamic resharding) |
| **Prevention** | Alert on `onde_disk_usage_ratio > 0.8` for 10 min (see `deploy/observability/prometheus-rules.yaml`); capacity plan with 2× retention buffer; budget `<dataDir>` at minimum 100 GiB per node |

---

## 10. Incident — mTLS handshake failure / `node-trust` rejection

| Aspect | Details |
|---|---|
| **Symptoms** | One node logs `TrustEstablishmentPolicy` denials; replication never starts between two nodes; gRPC peer-connect logs show TLS errors |
| **Likely causes** | (a) a node was redeployed with a fresh self-signed cert under a previously-trusted node-id (the trust log on peers still has the old fingerprint); (b) trust-log file under `<dataDir>/node-trust/` was modified or partially copied between nodes; (c) you turned `--tls=true` on one node but not its peers |
| **Diagnostic steps** | `openssl s_client -connect <peer>:7000 -showcerts </dev/null` — confirm both sides present a self-signed cert; `ls -la <dataDir>/node-trust/` and compare entries to the live cert fingerprint logged at startup; check `--tls` (`ONDE_STORE_TLS`) is consistent on every node |
| **Resolution** | Stop the affected peer; remove the stale entry from `<dataDir>/node-trust/<fingerprint>.json`; restart so TOFC re-establishes against the current cert. If `--tls` was misaligned, set it true on all nodes and restart |
| **Prevention** | Treat the trust log as derived state — never copy it between hosts. Keep `--tls` value uniform across the cluster. After a node-key rotation (§5), always purge the corresponding trust entry on peers |

---

## 11. Incident — network partition / split-brain

| Aspect | Details |
|---|---|
| **Symptoms** | Two subsets of the cluster each report a different `onde_cluster_active_set_size`; `onde_cluster_active_set_generation` diverges; SDK reads from the two sides return divergent state |
| **Likely causes** | Inter-node link failure; AZ-level outage; a security-group change blocked replication between subsets |
| **Diagnostic steps** | `onde_replication_phi` for the unreachable peers spikes; `nc -vz <other-side>:7000` from each subset; `onde_cluster_fenced_nodes_count > 0` on both sides simultaneously is a tell |
| **Resolution** | ⚠️ Choose **one subset as authoritative** (typically the one with a quorum, i.e. the side with 2 of the 3 nodes). Stop the minority-subset processes immediately to prevent further divergent writes. Restore network connectivity, then start the minority nodes — they will rejoin and re-stream from the authoritative side. If the minority side accepted writes during the partition that you want to preserve, contact support before restarting; the supported reconciliation tooling is post-v0.1.0 |
| **Prevention** | Network redundancy (dual NICs, multiple AZs); deploy across ≥ 3 AZs so a single-AZ outage cannot create a split. Alert on `onde_cluster_fenced_nodes_count > 0` sustained |

---

## 12. Incident — memory pressure / `OOMKilled`

| Aspect | Details |
|---|---|
| **Symptoms** | Pod restart loop in Kubernetes; `kubectl describe pod` shows `Reason: OOMKilled`; `container_memory_working_set_bytes` spikes to the limit before kill |
| **Likely causes** | (a) heap (`-Xmx`) too high relative to container memory limit (RocksDB block cache + JVM heap + native gRPC buffers must fit under the limit); (b) very large in-flight write batches or replication backlog; (c) memory leak in a customer extension |
| **Diagnostic steps** | `jcmd <pid> VM.flags` — confirm `-Xmx` is reasonable for the container limit (rule of thumb: `-Xmx` ≤ 50% of container limit because RocksDB native + Netty native eat the rest); `jcmd <pid> GC.heap_info` for live heap pressure; `jstat -gcutil <pid> 1s` for GC behaviour |
| **Resolution** | Raise the pod / container memory limit (`resources.limits.memory`) or lower `-Xmx`. Default Helm chart ships `4Gi` — bump to `8Gi` for sustained high-throughput workloads. If a heap dump is needed: `jcmd <pid> GC.heap_dump /tmp/heap.hprof` (do this *before* restart so the OOMing process can dump) |
| **Prevention** | Capacity-plan `-Xmx` ≤ 50% of container limit; alert on `process_cpu_usage > 0.9` and `jvm_memory_used_bytes / jvm_memory_max_bytes > 0.85` sustained |

---

## 13. Routine cluster-health verification

Use this as the canonical "is everything OK?" check after any procedure above.

### A. Process is up

```bash
# Kubernetes
kubectl -n onde get pods -l app.kubernetes.io/name=onde-store
# Docker
docker compose -f deploy/docker-compose.yml ps
# systemd
systemctl status onde-store.service
```

Every node must be `Running` / `Up` / `active (running)` and have logged
`[license] verified` and `[onde] node ... listening on :7000` since its last restart.

### B. gRPC port answers

```bash
for n in 1 2 3; do
  nc -vz store-${n}.internal 7000
done
```

A `succeeded` response confirms the gRPC server is bound and accepting connections.

### C. In-process metrics (no HTTP scrape at v0.1.0)

The metrics live in the in-process Micrometer `SimpleMeterRegistry`. To read them
without an HTTP endpoint:

```bash
# Find the JVM PID inside the pod / container
PID=$(jcmd | awk '/io.onde.store/ {print $1}')

# Dump every meter the registry holds
jcmd "$PID" Thread.print | head -50         # confirm process is alive
# (A purpose-built JMX exporter or attach script lands in a future release.
#  Until then, customer environments typically wire their own Prometheus
#  exporter as documented under the Helm chart's telemetry section.)
```

The healthy steady-state values you should see (per [metrics.md](observability/metrics.md)):

| Metric                                  | Healthy value                                |
|-----------------------------------------|----------------------------------------------|
| `onde_cluster_active_set_size`          | `3` on every node                            |
| `onde_cluster_healthy_backup_count`     | `2` on the leader                            |
| `onde_cluster_fenced_nodes_count`       | `0`                                          |
| `onde_cluster_replication_streams`      | `2` on the leader                            |
| `onde_node_health_mode`                 | `0` (healthy)                                |
| `onde_disk_status`                      | `0` (OK; `1` = warn, `2` = blocked)          |
| `onde_disk_usage_ratio`                 | < 0.8                                        |
| `onde_replication_phi` per peer         | < 5                                          |
| `onde_coordination_etcd_reachable`      | `1`                                          |

### D. Writes still work

Run the SDK round-trip from Phase 7 §4 of the [deployment guide](deployment.md). A
failed `send()` after any procedure in this runbook means the cluster is not back to
healthy — re-investigate before declaring all-clear.

---

## 14. Routine maintenance

| Task                                          | Cadence            | How |
|-----------------------------------------------|--------------------|-----|
| Backup rotation across the cluster            | daily              | §1, one node per day |
| Restore drill on a separate host              | quarterly          | §2 against last week's backup; verify a write round-trip after |
| License-expiry check                          | monthly            | `journalctl -u onde-store.service \| grep '[license] verified' \| tail -1` — confirm the `expires_at` field is more than 60 days out; renew via `support@onde.io` if not |
| Disk-headroom audit                           | weekly             | `df -h <dataDir>` on every node; alert at 80% used |
| Time-anchor egress check                      | weekly             | Confirm the node can reach `freetsa.org` and `timestamp.digicert.com` (D50.7 default TSA list); failures show as anchor-emitter errors in the logs |
| NTP / chrony health                           | weekly             | `chronyc tracking` on every node — `Last offset` should be within ±100 ms |
| Log rotation / aggregation                    | continuous         | Handled by the container engine + your log aggregator; no Onde-side action needed |
| Trust-log audit                               | per-incident       | After any node identity change, verify `<dataDir>/node-trust/` matches the expected peer set |
| Verify backups can be restored                | quarterly          | §2 on a non-production host; full restore + write round-trip |

---

## 14.5. Total cluster recovery from cold backup

⚠️ Catastrophic-loss procedure. Use when all 3 nodes are destroyed
simultaneously (datacenter loss, malicious destruction, ransomware
encrypting every replica, etc.). Restore the cluster from offline
backups stored in external object storage.

This is NOT the same as §2 (single-node restore from backup):
single-node restore relies on the surviving 2 nodes to refill the
restored node via replication. Total cluster loss has no surviving
peer — recovery starts from cold backups alone.

### Prerequisites

- Offline backups exist in external object storage per §1 (Backup
  procedure). Confirm before proceeding by listing the backup vault:
  `aws s3 ls s3://customer-onde-backups/$(date -u +%Y/%m/)/`
- Replacement hardware/instances provisioned, reachable from each
  other on the expected ports (default `9090` between nodes).
- Operator has access to:
  - License JWT (`WITNESS_LICENSE_KEY` / `STORE_LICENSE_KEY` env)
  - Per-node signing-key passphrase (file-backed) or PKCS#11 PIN
  - External storage credentials (`aws s3 cp` or equivalent)

### Procedure

```bash
# 1. Provision 3 fresh hosts. Pick stable hostnames (store-1 /
#    store-2 / store-3) — they must match the peer addresses the
#    surviving cluster will publish via etcd.

# 2. Stand up a FRESH etcd cluster. The pre-loss etcd state is gone;
#    the cluster will rebuild generation counters from gen=1.

# 3. Restore each node's data directory from the latest cold
#    backup tarball (parallel across the 3 hosts). Use §2 (Restore
#    from backup) on each host. Same backup-window tarball per node
#    so the chain heads are aligned at restore time.

# 4. Designate one node as the initial primary. Pick whichever
#    node's backup is most recent (`tar tzf $BACKUP | head` shows
#    the snapshot HLC); ties → lexicographic node-id.

# 5. Start ONLY the designated primary first. Confirm it boots
#    cleanly and the chain replays from disk without RocksDB
#    corruption errors:
sudo systemctl start onde-store.service
journalctl -u onde-store -n 200 -f
# Expect: "[license] verified", "starting in BACKUP role" (every
# Store boots as backup; the next step makes it primary).

# 6. Initial primary takes etcd-CAS ownership at gen=1. With no
#    competing peers running yet the CAS succeeds without contest.
#    If a bootstrap-primary CLI command isn't available, write the
#    etcd primary record directly:
etcdctl put /onde/primary/$PRODUCER_ID \
    '{"nodeId":"store-1","generation":1}'

# 7. Verify chain integrity on the restored primary BEFORE
#    accepting writes. Walk the chain from GENESIS forward and
#    confirm signatures + Merkle proofs hold:
onde query --data-dir=/var/onde --producer=$PRODUCER_ID --json | jq '.events | length'
# Spot-check using the verify CLI on an exported .owp range
# (see customer-success/shared/forensic-replay.md for the
# query → verify workflow). Expect chain integrity green.
# If FAILED → the cold backup is corrupt and the next-latest
# backup must be tried.

# 8. Start the other 2 nodes as backups. Each registers in etcd and
#    the primary's MultiBackupReplicationManager picks them up. Per
#    D46.2 TOFC each pair re-establishes mTLS trust on first
#    connect (with `clusterJoinAllowed=true`).
sudo systemctl start onde-store.service   # on store-2, store-3
journalctl -u onde-store -n 200 -f

# 9. Confirm cluster reaches HEALTHY:
#    - On the primary: onde_cluster_healthy_backup_count == 2
#    - On each backup: chain head matches primary's head (allow
#      for replication lag during catch-up)
#    - Per-node TOFC trust log under /var/onde/node-trust/ contains
#      entries for both peers
ls /var/onde/node-trust/

# 10. Smoke test: produce 100 events through the primary, verify
#     both backups receive via replication, and verify the chain
#     end-to-end.

# 11. Resume normal operations. Notify pilot customers; if there's
#     a chain gap between the last cold backup and the loss event,
#     customers need to re-produce events from that window.
```

### Post-recovery validation

- Cross-impl verification: run `onde-verify-python` against an
  `.owp` export and confirm byte-identical PASS verdict with the
  Java verifier — proves no subtle corruption during the restore
  + re-bootstrap cycle.
- Trust-log replay on each node: 2 peer entries per node (3 nodes
  × 2 peers = 6 entries total across the cluster).
- Smoke test: 100 events through the primary; every event achieves
  REGIONAL durability per §13 D.

### What customers lose

Cold-backup restore loses any events written between the last
backup and the loss event. Use §1 backup cadence to bound this
window — daily rotation means up to 24h of data potentially gone.
This is a tradeoff customers must accept under the v0.1.0
single-region operational model; multi-region replication (out of
scope per `deployment.md`) is the v0.2.0+ path to RPO=0.

**Customer-disclosure framing for pilot scoping:**

- v0.1.0 RPO is bounded by backup cadence (daily default → ≤24h).
- v0.1.0 RTO is bounded by §2 single-node restore time (~10-15 min)
  plus the cluster-rebootstrap procedure above (~30-45 min for a
  fresh etcd + 3-node bring-up).
- Customers with stricter RPO/RTO requirements should defer to the
  multi-region post-MVP roadmap.

---

## 15. Acceptance criteria for this runbook

The runbook is "good enough" if an on-call engineer can:

- Take a backup, restore it on a fresh node, and verify integrity — without escalating.
- Roll a minor-version upgrade across the 3-node cluster — without escalating.
- Diagnose any of the seven incident types in §6-§12 to a resolution step — without
  escalating.
- Rotate a node's signing key without downtime to the cluster as a whole — without
  escalating.

If any procedure fails in real-world execution: **update this runbook**. A runbook that
diverges from reality is worse than none at all. PR welcome — see the
[deployment guide](deployment.md) for the v0.1.0 surface this runbook is grounded in.

---

## See also

- [`deployment.md`](deployment.md) — initial cluster deployment, all CLI flags, and
  validation procedures
- [`observability/metrics.md`](observability/metrics.md) — full metrics catalog,
  including the "anticipated but not yet implemented" gap
- [`observability/logging.md`](observability/logging.md) — log format and key events to
  monitor
- [`observability/alerts.yaml`](observability/alerts.yaml) — Prometheus alerting rules
- [`pkcs11-setup.md`](pkcs11-setup.md) — HSM-backed signing setup (production-recommended)
- [`deploy/observability/prometheus-rules.yaml`](../deploy/observability/prometheus-rules.yaml) —
  shipped alert rules

## Read concurrency limits (F-STORE-QUERY-3 γ)

v0.1.x routes all `OndeQueryService` and `Pull` reads to the primary.
Backups reject these RPCs with `UNAVAILABLE` until promotion. The
single-node primary is architecturally lock-free for concurrent reads
(RocksDB LSM iterators and `SegmentManager`'s
single-writer-multi-reader contract — see
[`benchmarks/query-baseline.md`](../benchmarks/query-baseline.md)
methodology block).

The current characterised ceiling is **K = 25 concurrent readers**
while the writer sustains ~400 events/sec; under that load the
single-node write p99 measures 1.269 ms — comfortably below the 3-node
REGIONAL baseline of 5.854 ms. We have not observed write-side
saturation in the in-JVM measurement.

**Recommended pilot maximum** until per-pilot characterisation:
**K = 12** (the design's "K* / 2" headroom rule).

**Graduate to F-STORE-QUERY-3 option α when** a pilot projects
sustained read concurrency materially above K = 25, or when measured
read p99 under the pilot's actual workload exceeds the pilot's SLA.
Option α re-fences the backup's `promoted` flag to allow follower
reads on `OndeQueryService` without promoting the backup to writer.
Implementation is bounded (no wire-format change, no consistency
model rewrite); design at `/tmp/store-query-design.md` Section C.

See [`benchmarks/query-baseline.md`](../benchmarks/query-baseline.md)
for the measured percentiles per concurrency level. Re-run the
characterisation against representative hardware before pinning a
pilot SLA.
