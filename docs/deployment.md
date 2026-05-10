# Onde Store Deployment Guide

End-to-end procedure for deploying a 3-node Onde Store cluster in a single region. The
procedure is the same on bare metal, VMs, and Kubernetes — only the orchestration differs.

## Audience

Operations engineers deploying Onde Store for production use. Familiarity with Docker /
Kubernetes and basic distributed-systems concepts assumed (quorum writes, leader election,
sync replication). No prior Onde knowledge required.

## Scope

| In scope                                                       | Out of scope                                              |
|---------------------------------------------------------------|-----------------------------------------------------------|
| 3-node single-region cluster (active-leader + 2 backups)      | Multi-region replication                                  |
| Sync replication with quorum acknowledgement                  | Disaster recovery across geographic regions               |
| Persistent storage per node (RocksDB segments + Chronicle WAL) | Migration from existing event stores into Store           |
| Internal cluster networking (gossip, replication)             | Kubernetes operators / Helm charts (basic manifests only) |
| External gRPC endpoint for SDK clients                         | Multi-cluster federation                                  |
| Metrics + health-check endpoints                               |                                                           |

## Estimated time

| Phase                              | Time     |
|------------------------------------|----------|
| Initial deployment                 | 2-4 hrs  |
| Post-deployment validation         | 1 hr     |
| First production traffic (pilot)   | same day |
| First production traffic (integration with existing apps) | same week |

## Phase 1 — Prerequisites

### Compute

- **3 hosts** — VMs, bare metal, or Kubernetes nodes — with **different failure domains**
  (different physical disks, different cloud volumes, different availability zones)
- **Per-host resources**: 8 GB RAM minimum (16 GB recommended), 4+ CPU cores, 100+ GB
  persistent disk sized to retention policy
- **SSD recommended**; HDD acceptable for archival workloads only

### Network

- **Predictable inter-node latency** — target p99 below 5 ms within region
- **Inter-node ports**: `7000/tcp` (gossip) and `50051/tcp` (gRPC + replication)
- **Client-to-cluster port**: `50051/tcp` (gRPC)
- **Operator ports** (optional, internal): `9090/tcp` (Prometheus metrics),
  `9091/tcp` (health checks)
- **Time synchronisation**: every node must run `chrony` / `ntpd` against the same NTP
  source. Replication correctness depends on bounded clock skew.

### Persistent storage

- One persistent volume per node, mounted at `/var/lib/onde-store/` (subdirectories
  `data/`, `wal/`, `queues/`)
- The volumes must persist across container restarts; loss of any node's volume forces a
  full rebuild from peers (~~slow on large clusters)
- Different failure domains across nodes — losing the same disk hardware should not lose
  more than one node

### Operating system

- Linux: Ubuntu 22.04+, Debian 12+, RHEL 9+, or Amazon Linux 2023
- Container runtime: Docker 24+ or Kubernetes 1.28+ (we test against both)

### Image distribution

Per [`STRATEGY_DECISIONS.md`](https://github.com/aryamind-tech/onde/blob/main/STRATEGY_DECISIONS.md),
Onde Store is **not** published to Docker Hub or any public container registry. Customer
images are delivered via:

- **Private container registry** (your private GitHub Container Registry org, AWS ECR
  private, GCP Artifact Registry, etc.) — preferred
- **Signed `docker save` tar archives** delivered via signed S3 URLs — fallback for
  customers whose environment can't pull from a registry

Image distribution coordinates are issued at pilot start as part of your commercial
license agreement. Throughout this guide, we refer to the image as
`<private-registry>/aryamind/onde-store:0.1.0` — substitute the coordinates from your
delivery notes.

## Phase 2 — Key generation

Each node has its own ECDSA P-256 signing key. The cluster has a shared identity key for
membership.

```bash
# Per-node signing keys (run for each node)
for node in store-node-1 store-node-2 store-node-3; do
  mkdir -p keys/$node
  openssl ecparam -name prime256v1 -genkey -noout -out keys/$node/signing.pem
  openssl ec -in keys/$node/signing.pem -pubout -out keys/$node/signing.pub.pem
  chmod 0400 keys/$node/signing.pem
done

# Cluster identity key
mkdir -p keys/cluster
openssl ecparam -name prime256v1 -genkey -noout -out keys/cluster/identity.pem
openssl ec -in keys/cluster/identity.pem -pubout -out keys/cluster/identity.pub.pem
chmod 0400 keys/cluster/identity.pem
```

**Distribution**:

| File | Where it goes |
|---|---|
| `signing.pem` (per node) | **only** on its respective node, mode `0400`, owned by the `onde-store` UID |
| `signing.pub.pem` (per node) | **all** nodes (each node knows other nodes' public keys) |
| `identity.pem` | **all** nodes (cluster membership) |
| `identity.pub.pem` | **all** nodes |

For Kubernetes, deliver these via `kubectl create secret generic onde-store-keys
--from-file=keys/`. For Docker, mount the `keys/` directory read-only into the container.

Key rotation procedure: see [`docs/operations.md`](operations.md) §"Key rotation."

## Phase 3 — Configuration

Each node gets its own `store.yaml`. The only field that differs between nodes is
`cluster.node_id`.

```yaml
# /etc/onde-store/config/store.yaml on each node

cluster:
  # Same on all nodes.
  name: "production-eu-prod"

  # DIFFERENT per node — must match the directory layout used at key generation.
  node_id: "store-node-1"

  identity_key_path: "/etc/onde-store/keys/cluster/identity.pem"

  peers:
    - "store-node-1.internal:7000"
    - "store-node-2.internal:7000"
    - "store-node-3.internal:7000"

  replication:
    # Recommended: sync. Async is for non-MVP throughput-priority deployments.
    mode: sync
    # Writes ack after this many of 3 nodes confirm. 2-of-3 tolerates one node loss.
    min_replicas_for_ack: 2

  phi_accrual:
    threshold: 8.0
    grace_period_ms: 5000

identity:
  signing_key_path: "/etc/onde-store/keys/signing.pem"
  signing_key_passphrase_env: STORE_SIGNING_PASSPHRASE

  # D52 / 09.16 — alternative: opt into PKCS#11 hardware-backed signing.
  # The signing key never leaves the HSM; signature bytes are byte-identical
  # to the software path so verifiers see no difference. At v0.1.0 the Store
  # accepts the four PKCS#11 flags directly on the OndeNodeMain command line
  # (--pkcs11-library / --pkcs11-slot / --pkcs11-alias / --pkcs11-pin-env);
  # the YAML stanza below documents the intended v0.1.1 form for symmetry
  # with the Witness server (which already accepts the YAML form). For
  # v0.1.0 deployments, prefer the CLI flags — see docs/pkcs11-setup.md for
  # the SoftHSM2 (dev) and AWS CloudHSM (prod) walkthroughs.
  #
  # signing:
  #   type: pkcs11
  #   pkcs11:
  #     library: /opt/cloudhsm/lib/libcloudhsm_pkcs11.so
  #     slot: 0
  #     pin_env: HSM_PIN              # never inline in YAML
  #     key_alias: onde-store-key

storage:
  data_dir: "/var/lib/onde-store/data"
  wal_dir: "/var/lib/onde-store/wal"

  rocksdb:
    block_cache_size_mb: 1024
    write_buffer_size_mb: 64
    max_open_files: 5000

  chronicle:
    queue_dir: "/var/lib/onde-store/queues"
    rotation: HOURLY

server:
  grpc:
    bind_address: "0.0.0.0:50051"
    tls_enabled: true
    tls_cert_path: "/etc/onde-store/certs/server.pem"
    tls_key_path: "/etc/onde-store/certs/server.key.pem"
    client_auth: REQUIRED   # mutual TLS

observability:
  logging:
    level: INFO
    format: json
    output: stdout
  metrics:
    enabled: true
    bind_address: "0.0.0.0:9090"
    path: "/metrics"
  health:
    enabled: true
    bind_address: "0.0.0.0:9091"
```

**Why these defaults:** `sync` replication with a 2-of-3 quorum tolerates the loss of any
single node without write-availability impact and provides cryptographic durability proof
once an ack is returned. `phi_accrual.threshold: 8.0` matches our internal phi-accrual
testing — lower thresholds mark transient network blips as failures and trigger
unnecessary failovers; higher thresholds delay legitimate failure detection.

## Phase 4 — Docker single-host test deployment

For testing the deployment procedure on one host before committing to production
infrastructure. **Not for production.**

```yaml
# docker-compose.yml
version: "3.8"

services:
  store-node-1:
    image: <private-registry>/aryamind/onde-store:0.1.0
    container_name: store-node-1
    volumes:
      - ./config/node-1.yaml:/etc/onde-store/config/store.yaml:ro
      - ./keys/store-node-1:/etc/onde-store/keys:ro
      - store-data-1:/var/lib/onde-store
    environment:
      - STORE_SIGNING_PASSPHRASE
    networks:
      - onde-cluster
    ports:
      - "50051:50051"
      - "9090:9090"

  store-node-2:
    image: <private-registry>/aryamind/onde-store:0.1.0
    container_name: store-node-2
    volumes:
      - ./config/node-2.yaml:/etc/onde-store/config/store.yaml:ro
      - ./keys/store-node-2:/etc/onde-store/keys:ro
      - store-data-2:/var/lib/onde-store
    environment:
      - STORE_SIGNING_PASSPHRASE
    networks:
      - onde-cluster
    ports:
      - "50052:50051"
      - "9092:9090"

  store-node-3:
    image: <private-registry>/aryamind/onde-store:0.1.0
    container_name: store-node-3
    volumes:
      - ./config/node-3.yaml:/etc/onde-store/config/store.yaml:ro
      - ./keys/store-node-3:/etc/onde-store/keys:ro
      - store-data-3:/var/lib/onde-store
    environment:
      - STORE_SIGNING_PASSPHRASE
    networks:
      - onde-cluster
    ports:
      - "50053:50051"
      - "9093:9090"

volumes:
  store-data-1:
  store-data-2:
  store-data-3:

networks:
  onde-cluster:
    driver: bridge
```

Single-host limitations:

- All three "nodes" share one disk's failure domain — a disk failure takes the whole
  cluster down. Fine for testing config; not production.
- Network is a Docker bridge; latency profile differs from cross-host.
- Resource competition between nodes — under load they contend for the same CPU/RAM.

Production must use 3 separate hosts with different failure domains.

## Phase 5 — Kubernetes production deployment

```yaml
# onde-store.statefulset.yaml
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: onde-store
spec:
  serviceName: onde-store-headless
  replicas: 3
  selector:
    matchLabels:
      app: onde-store
  template:
    metadata:
      labels:
        app: onde-store
    spec:
      affinity:
        # Prevent two replicas from landing on the same node.
        podAntiAffinity:
          requiredDuringSchedulingIgnoredDuringExecution:
            - labelSelector:
                matchLabels:
                  app: onde-store
              topologyKey: kubernetes.io/hostname
      containers:
        - name: onde-store
          image: <private-registry>/aryamind/onde-store:0.1.0
          ports:
            - { containerPort: 50051, name: grpc }
            - { containerPort: 7000,  name: gossip }
            - { containerPort: 9090,  name: metrics }
            - { containerPort: 9091,  name: health }
          envFrom:
            - secretRef:
                name: onde-store-env   # holds STORE_SIGNING_PASSPHRASE
          volumeMounts:
            - { name: data,   mountPath: /var/lib/onde-store }
            - { name: config, mountPath: /etc/onde-store/config, readOnly: true }
            - { name: keys,   mountPath: /etc/onde-store/keys,   readOnly: true }
          resources:
            requests: { memory: 4Gi, cpu: 1000m }
            limits:   { memory: 8Gi, cpu: 2000m }
          livenessProbe:
            httpGet: { path: /livez,  port: 9091 }
            initialDelaySeconds: 30
            periodSeconds: 10
          readinessProbe:
            httpGet: { path: /readyz, port: 9091 }
            initialDelaySeconds: 60
            periodSeconds: 5
      volumes:
        - name: config
          configMap:
            name: onde-store-config
        - name: keys
          secret:
            secretName: onde-store-keys
  volumeClaimTemplates:
    - metadata:
        name: data
      spec:
        accessModes: [ReadWriteOnce]
        storageClassName: fast-ssd
        resources:
          requests:
            storage: 100Gi
---
apiVersion: v1
kind: Service
metadata:
  name: onde-store-headless
spec:
  clusterIP: None
  selector: { app: onde-store }
  ports:
    - { port: 50051, name: grpc }
    - { port: 7000,  name: gossip }
---
apiVersion: v1
kind: Service
metadata:
  name: onde-store
spec:
  selector: { app: onde-store }
  ports:
    - { port: 50051, name: grpc }
---
apiVersion: policy/v1
kind: PodDisruptionBudget
metadata:
  name: onde-store-pdb
spec:
  minAvailable: 2
  selector:
    matchLabels:
      app: onde-store
```

**Why StatefulSet not Deployment:** Onde Store nodes have stable identities tied to their
signing keys. A Deployment would assign new pod names (and therefore new identities) on
restart, breaking cluster membership. StatefulSet's `metadata.name` of
`onde-store-{0,1,2}` is stable across restarts.

**Why podAntiAffinity:** the cluster tolerates losing one node; if two replicas land on
the same Kubernetes node and that node fails, you lose two of three replicas
simultaneously. The anti-affinity rule prevents it.

**Why PodDisruptionBudget:** during cluster maintenance (kubectl drain, cluster upgrade),
Kubernetes won't evict pods if doing so would drop below `minAvailable`. With
`minAvailable: 2` on a 3-replica StatefulSet, an operator can drain one node at a time
without breaking quorum.

**Storage class `fast-ssd`:** define this in your cluster ahead of time — Onde Store's
write performance is bounded by disk latency. Using a slow `standard` storage class will
multiply replication latency.

## Phase 6 — Validation

After deployment, run these checks **in order**. Each check builds on the previous one;
stop at the first failure and consult the troubleshooting section.

### 1. All nodes Ready

```bash
# Kubernetes
kubectl get pods -l app=onde-store

# Expected: 3 pods, all 1/1 Ready, status Running

# Docker
docker compose ps

# Expected: 3 containers, all Up
```

### 2. Each node's metrics endpoint responds

```bash
for n in 1 2 3; do
  echo "--- store-node-$n ---"
  curl -sf "http://store-node-$n.internal:9090/metrics" | head -5
done
```

Each node should return Prometheus-format metrics. A 4xx/5xx or connection refusal means
the node is up but its observability stack didn't initialise — check logs.

### 3. Cluster membership is correct

```bash
curl -sf "http://store-node-1.internal:9091/cluster-status" | jq .
```

Expected output: 3 nodes listed, all `state: LIVE`. Any node showing `state: SUSPECTED`
or `state: DEAD` indicates a gossip / network problem — verify port 7000 connectivity
between nodes.

### 4. Write a test event from the SDK

```java
OndeClient client = OndeClient.builder()
    .clusterEndpoints(List.of(
        "store-node-1.internal:50051",
        "store-node-2.internal:50051",
        "store-node-3.internal:50051"))
    .tlsConfig(/* mutual TLS */)
    .build();

OndeEvent event = client.producer("test-validation")
    .write()
    .payload("hello".getBytes())
    .send();

System.out.println("Wrote: " + event.hash());
```

The `send()` call must complete within the configured timeout. If it hangs, sync
replication is failing — check the replication-lag metric on each node.

### 5. Tolerate one-node loss

```bash
# Stop node 2
kubectl delete pod onde-store-1   # in Kubernetes; index is 0-based
# OR
docker compose stop store-node-2

# Re-run the SDK write — it must succeed (quorum is 2-of-3, one node down is tolerable)
```

### 6. Recovery on rejoin

```bash
# Restart node 2; observe it catches up
kubectl rollout restart statefulset/onde-store
# OR
docker compose start store-node-2

# Check replication-lag metric — should briefly spike then settle
curl -sf "http://store-node-2.internal:9090/metrics" | grep replication_lag
```

### 7. Replication metrics within bounds

After the cluster has been running for 10+ minutes:

```bash
for n in 1 2 3; do
  echo "--- store-node-$n ---"
  curl -sf "http://store-node-$n.internal:9090/metrics" | \
    grep -E "(replication_lag|active_set_size|phi_value)"
done
```

Expected:

- `replication_lag` < 100 ms p99 in steady state
- `active_set_size` = 3 on the leader
- `phi_value` for each peer < 5.0 in steady state

## Phase 7 — Client connection

Customer applications connect using the SDK:

```java
OndeClient client = OndeClient.builder()
    .clusterEndpoints(List.of(
        "store-node-1.internal:50051",
        "store-node-2.internal:50051",
        "store-node-3.internal:50051"))
    .tlsConfig(/* mutual TLS config */)
    .build();
```

Client behaviour:

- Connects to any node; gets routed to the active leader for writes
- Automatic failover if connected node becomes unreachable
- Sync writes wait for replication acknowledgement from the configured quorum
- Reads served from the connected node by default; configurable for
  read-after-write consistency (`ReadConsistency.STRONG` forces leader-side reads)

For pre-MVP details on the SDK contract see
[`onde-sdk-java/README.md`](https://github.com/aryamind-tech/onde-sdk-java/blob/main/README.md).

## Phase 8 — Common deployment failures

| Symptom                                          | Likely cause                                           | Resolution |
|--------------------------------------------------|--------------------------------------------------------|------------|
| Cluster won't form (nodes report each other DEAD)| Gossip port 7000 blocked between nodes                 | Confirm firewall / security-group rules; `nc -vz <peer>:7000` from each node |
| Replication lag growing without bound            | Network latency to one node, or that node's disk slow | Check inter-node ping; check disk-write metrics on the lagging node |
| RocksDB compaction stalling                      | Disk full or `block_cache_size_mb` too small           | Free disk; raise block cache; consider rotating older segments to S3 |
| TLS handshake failures                           | Cert/key mismatch, expired certs, or wrong CA chain    | Verify with `openssl s_client -connect <node>:50051`; rotate if expired |
| `OOMKilled` in Kubernetes                        | Memory limit too low for sustained workload            | Raise `resources.limits.memory` to 8 GiB or higher |
| Cluster keeps electing new leader                | `phi_accrual.threshold` too low; or genuine instability | Raise threshold to 9-10 if network is normally jittery; investigate node health if not |
| Writes succeed locally but never replicate       | Async-replication mode silently configured             | Confirm `cluster.replication.mode: sync` in every node's config |
| `signing_key_passphrase_env` set but key unencrypted | Mismatch between key and passphrase env var          | Either remove the env-var ref or re-encrypt the key with the passphrase |

For each, the operations runbook ([`docs/operations.md`](operations.md)) carries the
detailed incident-response procedures.

## See also

- [`docs/operations.md`](operations.md) — day-2 operations runbook (incidents, restarts,
  rebuilds, key rotation)
- [`docs/observability.md`](observability.md) — metrics catalog, dashboards, alert rules
- [`docs/configuration-reference.md`](configuration-reference.md) — every YAML field
  accepted by Onde Store (post-08.04 deliverable)
- [Onde meta-repo](https://github.com/aryamind-tech/onde) — technical specification +
  cross-cutting documentation
