# Onde Store Operations Runbook

Day-2 operations procedures for Onde Store: backup, restore, upgrade, node replacement, key
rotation, and incident response.

## Audience

On-call engineers and ops staff responsible for running Onde Store in production. Assumes
familiarity with the [Deployment Guide](deployment.md); read that first if you have not
deployed Onde Store before.

## Conventions

- ⚠️ marks **irreversible actions** — data loss possible if the procedure is interrupted
  or applied to the wrong target.
- 🔒 marks **security-sensitive procedures** — key handling, identity changes.
- ⏱️ marks **time-sensitive procedures** — replication-affecting changes that disrupt
  cluster availability briefly.

## Procedures

### 1. Backup

#### What gets backed up

- RocksDB segments at `/var/lib/onde-store/data/segments/`
- WAL at `/var/lib/onde-store/wal/`
- Chronicle queues at `/var/lib/onde-store/queues/` (optional — they rebuild from
  segments on restore, but having them speeds up recovery)
- Configuration at `/etc/onde-store/config/`
- 🔒 Signing keys at `/etc/onde-store/keys/` — back these up **separately** to a different
  encryption-at-rest location with stricter access control. Never co-mingle key backups
  with state backups.

#### What does NOT get backed up

- TLS certs (regenerate on restore from your CA)
- Logs (cycle to your log aggregator; not part of state)
- Per-node identity public keys (these live in `cluster.peers` config; redeploy to
  recover)

#### Online backup (no downtime)

⚠️ Run on the **FOLLOWER** node only, not the active leader. Running on leader can pause
writes during snapshot.

```bash
# 1. Identify a follower
curl -sf http://store-node-1.internal:9091/cluster-status | jq '.nodes[] | select(.role=="FOLLOWER")'

# 2. Create RocksDB checkpoint (cheap — uses hard links, not data copies)
NODE=store-node-2
TIMESTAMP=$(date -u +%Y%m%d-%H%M%S)
kubectl exec onde-store-1 -- /opt/onde-store/bin/rocksdb-checkpoint \
  --src /var/lib/onde-store/data \
  --dst /var/lib/onde-store/backup-$TIMESTAMP

# 3. Tar the checkpoint
kubectl exec onde-store-1 -- \
  tar czf /var/lib/onde-store/backup-$TIMESTAMP.tar.gz \
          /var/lib/onde-store/backup-$TIMESTAMP

# 4. Copy off-host (S3, NFS, etc.)
kubectl cp onde-store-1:/var/lib/onde-store/backup-$TIMESTAMP.tar.gz \
           ./backups/store-backup-$TIMESTAMP.tar.gz
aws s3 cp ./backups/store-backup-$TIMESTAMP.tar.gz \
          s3://customer-onde-backups/$(date +%Y/%m/%d)/

# 5. Clean up local copies on the node
kubectl exec onde-store-1 -- \
  rm -rf /var/lib/onde-store/backup-$TIMESTAMP /var/lib/onde-store/backup-$TIMESTAMP.tar.gz
```

#### Recommended schedule

- **Daily** incremental (RocksDB checkpoints are inherently incremental via hard links)
- **Weekly** full archive copy to long-term storage
- **Pre-upgrade** snapshot — always, before any version upgrade. See §3.

#### Verification

After every backup, verify the tarball is readable:

```bash
tar tzf store-backup-$TIMESTAMP.tar.gz | head -20
# Should list segment files
```

Once a month: do a **full restore-test** on a separate environment to verify backups are
usable, not just present. A backup that's never restored is not a backup.

---

### 2. Restore from backup

⚠️ This procedure replaces a node's state with a backup. The node being restored will
lose any state newer than the backup.

#### When to restore

- Disk failure on a node
- Corrupted RocksDB state
- Reverting a botched upgrade (see §3)

#### When NOT to restore

- Cluster split-brain → use §11 (Network partition) instead
- Replication lag → let replication catch up; restore is for data **loss**, not lag
- Single bad event → events are immutable on a chain; per-event surgery is not supported

#### Procedure

1. Stop the affected node:

   ```bash
   kubectl delete pod onde-store-1   # 0-based; the affected node is "store-node-2"
   # OR
   docker compose stop store-node-2
   ```

2. ⚠️ Wipe the data directory:

   ```bash
   rm -rf /var/lib/onde-store/data/*
   rm -rf /var/lib/onde-store/wal/*
   rm -rf /var/lib/onde-store/queues/*
   ```

3. Restore from backup:

   ```bash
   aws s3 cp s3://customer-onde-backups/2026/05/01/store-backup-20260501-0300.tar.gz - | \
     tar xzf - -C /var/lib/onde-store/data/
   ```

4. Restart the node:

   ```bash
   kubectl scale statefulset onde-store --replicas=3
   # OR
   docker compose start store-node-2
   ```

5. Verify replication catch-up:

   ```bash
   watch 'curl -sf http://store-node-2.internal:9090/metrics | grep replication_lag'
   # Should decrease toward zero over time
   ```

6. Verify cluster health:

   ```bash
   curl -sf http://store-node-2.internal:9091/cluster-status | jq .
   # All 3 nodes should be HEALTHY within 5-15 minutes (depending on backlog size)
   ```

---

### 3. Version upgrade (rolling)

⏱️ Onde Store supports rolling upgrades for minor and patch versions (`0.1.x → 0.1.y`,
and `0.x → 0.y` if release notes flag the version as compatible). Major version upgrades
may require additional steps documented per-version.

#### Pre-upgrade checklist

- [ ] Read release notes for breaking changes
- [ ] Take a fresh backup of cluster state (§1) — non-negotiable
- [ ] Verify cluster is HEALTHY (no replication lag, no failed nodes)
- [ ] Schedule maintenance window if customer SLAs require notice
- [ ] Have rollback plan ready

#### Procedure

1. Update Docker image tag in deployment (Kubernetes StatefulSet `image` field, or
   `docker-compose.yml`'s `image` field):

   ```bash
   kubectl set image statefulset/onde-store \
     onde-store=<private-registry>/aryamind/onde-store:0.1.1
   ```

2. Roll one node at a time. Kubernetes default rolling strategy upgrades one pod at a
   time:

   ```bash
   kubectl rollout status statefulset/onde-store --watch
   ```

3. Between each node restart, verify cluster health:

   ```bash
   curl -sf http://store-node-N.internal:9091/cluster-status | jq '.health'
   # Must be "HEALTHY" before next node restarts; the rollout pauses if not.
   ```

4. After all nodes upgraded, run end-to-end test:
   - Write a test event via SDK
   - Generate a `.owp` via `onde witness`
   - Verify the `.owp` via `onde-verify`
   - Confirm round-trip succeeds

#### Rollback

⚠️ Rolling rollback is only safe for minor/patch versions. Major versions may require
restore from backup.

```bash
kubectl set image statefulset/onde-store \
  onde-store=<private-registry>/aryamind/onde-store:0.1.0
```

If rollback fails or the new version corrupted state: stop the cluster, restore from the
pre-upgrade backup on each node (§2), restart cluster.

---

### 4. Replacing a failed node

⏱️ Use this procedure when a node's hardware fails or it must be permanently replaced.
For temporary node downtime, just let the existing node restart — replication catches up
automatically.

#### When to replace

- Permanent hardware failure
- Security compromise — node may be tainted
- Cluster topology change (moving to a different host)

#### Procedure

1. Mark the failed node as out so the cluster stops waiting for it:

   ```bash
   curl -X POST http://store-node-1.internal:9091/cluster/remove-node \
     -d '{"node_id":"store-node-2"}'
   ```

2. Verify cluster is operating with N-1 nodes:

   ```bash
   curl -sf http://store-node-1.internal:9091/cluster-status | jq .
   # Should show 2 healthy nodes; replication continues with min_replicas_for_ack=2
   ```

3. Provision a new host. Reuse the failed node's `node_id` only if you've cleared its
   identity from the cluster (step 1 does this). Otherwise use a fresh `node_id` like
   `store-node-2-replacement`.

4. 🔒 Generate or restore signing keys for the new node:

   - **If the failed node was security-compromised**: generate **fresh** keys. Do NOT
     reuse signing keys from the failed node. Distribute the new public key to all
     surviving nodes' allowed-keys list.

   ```bash
   openssl ecparam -name prime256v1 -genkey -noout -out signing.pem
   openssl ec -in signing.pem -pubout -out signing.pub.pem
   chmod 0400 signing.pem
   ```

5. Deploy the new node with config pointing to the cluster (see deployment guide §3).

6. New node bootstraps from peers (no backup restore needed if replication is keeping up):

   ```bash
   curl -sf http://store-node-2-replacement.internal:9091/cluster-status | jq '.role'
   # JOINING → CATCHING_UP → FOLLOWER over several minutes
   ```

7. Update other nodes' configs to know about the replacement, and roll-restart them one
   at a time to pick up the new peer list.

---

### 5. 🔒 Key rotation

Per security best practice, signing keys should rotate periodically — annually for
production, more frequently if compliance requires.

#### Pre-rotation checklist

- [ ] Generate new signing key per node
- [ ] Distribute new public keys to all peers
- [ ] Verify cluster acceptance of new public keys
- [ ] Schedule maintenance window
- [ ] Have rollback to old keys ready (keep old private keys in a sealed envelope until
      grace period expires)

#### Procedure

1. Generate the new keypair on each node:

   ```bash
   for n in 1 2 3; do
     openssl ecparam -name prime256v1 -genkey -noout \
       -out keys/store-node-$n/signing-new.pem
     openssl ec -in keys/store-node-$n/signing-new.pem -pubout \
       -out keys/store-node-$n/signing-new.pub.pem
   done
   ```

2. Distribute every new **public** key to every node's allowed-keys list (so the new
   public keys are accepted by peers before the new private keys start signing).

   ```bash
   # On each node, update /etc/onde-store/allowed-keys/ to include all new pub.pem files
   ```

3. ⏱️ Roll one node at a time, swapping in the new private key:

   ```bash
   # On each node:
   mv /etc/onde-store/keys/signing.pem    /etc/onde-store/keys/signing-old.pem
   mv /etc/onde-store/keys/signing-new.pem /etc/onde-store/keys/signing.pem
   chmod 0400 /etc/onde-store/keys/signing.pem
   # Restart the node; verify peers accept the new signature.
   ```

4. After all nodes rotated and verified, deprecate the old public keys from the
   allowed-keys list. Keep the old private keys archived offline for the grace period
   (typical: 90 days) in case verification of historical events still needs them.

---

### 6. Incident — high replication lag

| Aspect | Details |
|---|---|
| **Symptoms** | `onde_replication_lag_seconds` > 5s on one node; alert fires; consumer reads from that node return stale data |
| **Likely causes** | (a) network latency between nodes; (b) slow disk on the lagging node; (c) heavy compaction load on the lagging node |
| **Diagnostic steps** | (a) `ping -c 100 lagging-node` from peers — p99 should be < 5 ms; (b) `iostat -xm 5` on the node — `await` should be < 5 ms for SSD; (c) `curl /metrics \| grep rocksdb_compaction` — look for stalls |
| **Resolution** | Network: investigate NIC, switch, or noisy neighbour. Disk: check for failing drive (`smartctl`); rotate to fresh storage if degraded. Compaction: temporarily reduce write rate; raise `block_cache_size_mb`; consider archival of old segments |
| **Prevention** | Capacity-plan disk IOPS and inter-node latency before adding workload; monitor `phi_value` per peer for early warning |

### 7. Incident — cluster won't form

| Aspect | Details |
|---|---|
| **Symptoms** | Nodes report each other as `DEAD` in `/cluster-status`; gossip never converges |
| **Likely causes** | Port 7000 blocked between nodes; identity key mismatch; clock skew |
| **Diagnostic steps** | `nc -vz <peer> 7000` from each node; verify all nodes have the same `cluster.identity_key_path` content; `chronyc tracking` to confirm time sync |
| **Resolution** | Open the port; redistribute the identity key; fix NTP |
| **Prevention** | Pre-deployment connectivity check; identity-key checksum verification at deploy time |

### 8. Incident — RocksDB compaction stalling

| Aspect | Details |
|---|---|
| **Symptoms** | Writes time out; `rocksdb_pending_compaction_bytes` keeps growing; CPU pegged on one node |
| **Likely causes** | Disk full; `block_cache_size_mb` too small for workload; `max_open_files` exhausted |
| **Diagnostic steps** | `df -h /var/lib/onde-store`; `lsof \| wc -l`; check RocksDB log under data dir |
| **Resolution** | Free disk (rotate old segments to archival storage); raise block cache to 2-4 GB; raise `max_open_files` and matching OS `ulimit -n` |
| **Prevention** | Monitor `rocksdb_compaction_pending_bytes` with an alert at 1 GB |

### 9. Incident — disk filling up

| Aspect | Details |
|---|---|
| **Symptoms** | `node_filesystem_avail_bytes < 10% capacity`; alerts fire from `DiskSpaceGuard` |
| **Likely causes** | Retention policy not in place; segment rotation paused; backup files left on disk |
| **Diagnostic steps** | `du -sh /var/lib/onde-store/*`; check `segments/` size growth rate |
| **Resolution** | Implement archival to S3 for old segments; clear backup tarballs after off-host copy succeeds; shrink WAL retention if safe per your durability target |
| **Prevention** | Capacity plan with 2× retention buffer; alert at 75% disk usage |

### 10. Incident — TLS certificate expiration

| Aspect | Details |
|---|---|
| **Symptoms** | `tls handshake failure` in client logs; replication errors with `expired certificate` |
| **Likely causes** | Cert expired; cert rotated on one side but not all peers |
| **Diagnostic steps** | `openssl x509 -enddate -noout -in /etc/onde-store/certs/server.pem`; compare across nodes |
| **Resolution** | Issue new certs from your CA; deploy to all nodes simultaneously (cert+key); roll-restart the cluster |
| **Prevention** | Monitor `cert_expiry_days_remaining` metric; alert at 30 days remaining; automate via cert-manager (Kubernetes) |

### 11. Incident — network partition / split-brain

| Aspect | Details |
|---|---|
| **Symptoms** | Two subsets of the cluster each elect a leader; writes succeed on both sides; consumers see divergent state |
| **Likely causes** | Inter-node link failure; AZ-level outage |
| **Diagnostic steps** | `phi_value` spikes; `/cluster-status` from each subset shows different `active_set`; logs show fence-token bumps |
| **Resolution** | ⚠️ Choose one subset as authoritative. The other side's writes after the partition must be reconciled (replay or discard). The fencing protocol prevents both sides from acknowledging the same write to the same client, but consumer-side state may still need reconciliation. |
| **Prevention** | Network redundancy; cross-AZ deployment with min 3 AZs; alert on `phi_value > 5` sustained |

### 12. Incident — memory pressure / OOMKill

| Aspect | Details |
|---|---|
| **Symptoms** | Pod restart loop; `kubectl describe pod` shows `Reason: OOMKilled`; `container_memory_working_set_bytes` near limit |
| **Likely causes** | `block_cache_size_mb` set too high relative to container limit; large in-flight batches |
| **Diagnostic steps** | Compare `block_cache_size_mb` config (`storage.rocksdb`) with container `resources.limits.memory` |
| **Resolution** | Raise container memory limit OR reduce block cache. Default 1 GB block cache fits comfortably in a 4 GiB pod; 2 GB block cache wants 6+ GiB pod |
| **Prevention** | Don't set block cache > 25% of pod memory limit |

---

### 13. Routine maintenance

| Task | Cadence | How |
|---|---|---|
| Log rotation     | continuous (handled by container engine + log aggregator) | n/a — verify logs reach aggregator |
| Metrics retention | per Prometheus config             | follow your Prometheus retention policy |
| WAL truncation   | automatic after segment rotation  | verify by watching `wal/` size; raise alert if it grows unbounded |
| Old segment archival to S3 | quarterly (post-MVP automation) | manual at MVP — `find data/segments -mtime +90` then rotate |
| Health-check audit | monthly                         | confirm `/livez` and `/readyz` return correctly during planned chaos tests |

## Acceptance criteria for this runbook

The runbook is "good" if an on-call engineer can:

- Take a backup, restore it on a fresh node, and verify integrity — without escalating
- Roll a minor-version upgrade across the 3-node cluster — without escalating
- Diagnose any of the 7 incident types listed in §6-§12 to the resolution step — without
  escalating

If any procedure fails in real-world execution: **update this runbook**. The value is in
keeping it current with reality.

## See also

- [`docs/deployment.md`](deployment.md) — initial cluster deployment
- [`docs/observability.md`](observability.md) — metrics catalog, dashboards, alert rules
- [`STRATEGY_DECISIONS.md`](https://github.com/aryamind-tech/onde/blob/main/STRATEGY_DECISIONS.md) — Onde
  distribution and licensing strategy
