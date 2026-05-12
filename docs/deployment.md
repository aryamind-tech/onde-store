# Onde Store Deployment Guide

End-to-end procedure for deploying a 3-node Onde Store cluster in a single region.
This guide documents the **v0.1.0** deployment surface — the artifacts in
[`deploy/`](../deploy/) plus the runtime flags accepted by `OndeNodeMain`. Anything
described as "post-v0.1.0" is a forward reference to a future release; do not rely on
those fields today.

## Audience

Operations engineers deploying Onde Store for production use. Familiarity with Docker /
Kubernetes and basic distributed-systems concepts assumed (quorum writes, leader election,
sync replication). No prior Onde knowledge required.

## Scope

| In scope                                                   | Out of scope                                                  |
|------------------------------------------------------------|---------------------------------------------------------------|
| 3-node single-region cluster                               | Multi-region replication                                      |
| Sync replication with active-set quorum                    | Disaster recovery across geographic regions                   |
| Persistent storage per node (RocksDB segments + CAS)       | Migration from existing event stores into Store               |
| Internal cluster networking (gRPC + replication)           | Custom Kubernetes operators                                   |
| External gRPC endpoint for SDK clients (mTLS, D46)         | Multi-cluster federation                                      |
| Time-anchoring proofs (FreeTSA + DigiCert, D50.7)          | Customer-managed TSA bring-your-own (post-v0.1.0)             |
| License-key gated startup (08.01 Phase 3)                  | Per-event entitlement enforcement (post-v0.1.0)               |

## Estimated time

| Phase                              | Time     |
|------------------------------------|----------|
| Initial deployment                 | 2-4 hrs  |
| Post-deployment validation         | 1 hr     |
| First production traffic (pilot)   | same day |

## Deployment artifacts

This guide references the artifacts shipped under [`deploy/`](../deploy/) — see
[`deploy/README.md`](../deploy/README.md) for the inventory and quick-start commands.
The three supported deployment paths (Docker Compose, Helm, systemd) all consume the
same `onde-store:0.1.0` image and the same set of CLI flags / environment variables.

```
deploy/
  docker/                       <- Dockerfile + entrypoint.sh
  docker-compose.yml            <- 3-node single-host cluster (dev / pilot)
  helm/onde-store/              <- minimal Helm chart (Deployment + Service + ConfigMap)
  systemd/onde-store.service    <- bare-metal unit file
  observability/
    prometheus-rules.yaml       <- alerting rules (replication lag, disk, node-down)
```

---

## Phase 1 — Prerequisites

### Compute

- **3 hosts** — VMs, bare metal, or Kubernetes nodes — with **different failure domains**
  (different physical disks, different cloud volumes, different availability zones)
- **Per-host resources** (matches the Helm chart defaults in
  [`deploy/helm/onde-store/values.yaml`](../deploy/helm/onde-store/values.yaml)):
  - Requests: 1 CPU, 2 GiB RAM
  - Limits: 2 CPU, 4 GiB RAM
  - 100 GiB persistent disk sized to retention policy
- **SSD recommended**; HDD acceptable for archival workloads only

### Network

- **Predictable inter-node latency** — target p99 below 5 ms within region
- **Single TCP port per node**: `7000/tcp` for both client gRPC and inter-node
  replication. The `--port` flag controls it (default `7000`).
- **Operator port** (optional, internal): `9090/tcp` is reserved in the Dockerfile and
  Helm chart for future Prometheus scraping. The v0.1.0 binary does **not** start an
  HTTP metrics endpoint of its own — metrics live in the in-process Micrometer registry
  (`io.onde.store.OndeNodeServer.meterRegistry()`); operators wire their preferred
  exporter (Prometheus simpleclient HTTP, OTLP, etc.) by extending the runtime.
  Reference dashboards land in 13-08.04.
- **Time synchronisation**: every node must run `chrony` / `ntpd`. Replication
  correctness depends on bounded clock skew, and the bundled time-anchoring scheduler
  (D50.7) issues TSA requests that fail if the local clock drifts beyond the TSA's
  accepted window.

### Persistent storage

- One persistent volume per node, mounted at `/var/onde` (the entrypoint default — see
  [`deploy/docker/entrypoint.sh`](../deploy/docker/entrypoint.sh) `ONDE_STORE_DATA_DIR`).
- The volume must persist across container / process restarts; loss of any node's volume
  forces a rebuild from peers.
- Different failure domains across nodes — losing the same disk hardware should not lose
  more than one node.

### Operating system

- Linux: Ubuntu 22.04+, Debian 12+, RHEL 9+, or Amazon Linux 2023
- Container runtime: Docker 24+ or Kubernetes 1.28+
- Java is bundled inside the container image (`eclipse-temurin:21-jre-jammy`); for the
  systemd path you supply your own JRE 21 (the unit calls `/usr/bin/java`).

### Image distribution

Per `STRATEGY_DECISIONS.md`, Onde Store is **not** published to Docker Hub or any public
registry. Customer images are delivered via:

- **Private container registry** (your private GitHub Container Registry org, AWS ECR
  private, GCP Artifact Registry, etc.) — preferred
- **Signed `docker save` tar archives** delivered with the SBOM + cosign signature
  produced by `.github/workflows/build-store.yml` — fallback for air-gapped customers

Image distribution coordinates are issued at pilot start as part of your commercial
license agreement. Throughout this guide the image is referenced as `onde-store:0.1.0`;
override `image.repository` in your Helm values (or substitute the registry-qualified
tag in `docker-compose.yml`) once your registry coordinates are known.

### License key

Onde Store refuses to start without a customer-issued license key. The key is a
signed JWT (RS256, verified against the bundled Aryamind public key — see
[`io.onde.store.license.LicenseVerifier`](../store-server/src/main/java/io/onde/store/license/LicenseVerifier.java)).
The key is delivered out-of-band by Aryamind support
(`support@onde.io`). Two ways to feed it to the node:

| Method                                    | Where it lives                                |
|-------------------------------------------|-----------------------------------------------|
| `STORE_LICENSE_KEY` environment variable  | docker-compose `environment:`, Kubernetes secret, systemd `EnvironmentFile` |
| `--license-key=<value>` CLI flag          | Wins over the env var if both are set         |

A missing or expired key fails fast with exit code `2` *before* opening sockets or
RocksDB column families (08.01 Phase 3).

---

## Phase 2 — Node identity and keys

Each node has its own ECDSA P-256 keypair used to sign the events it produces. Two
options are supported at v0.1.0:

### Option A — File-backed key (default)

The node loads its private key from `--key-file` (default `~/.onde/node.key`,
encrypted PKCS#8 PEM). If the file does not exist on first boot, the node generates a
fresh keypair and writes both `node.key` (encrypted) and `node.key.pub`.

The encryption passphrase is read from the `ONDE_KEY_PASSPHRASE` environment variable
(see [`io.onde.store.crypto.PassphraseProvider`](../store-server/src/main/java/io/onde/store/crypto/PassphraseProvider.java)).
If the variable is unset and the process has a controlling TTY the user is prompted; in
container deployments always supply the env var.

```bash
# Pre-generate a key (optional — the node will do this for you on first boot)
mkdir -p ./keys/store-1
ONDE_KEY_PASSPHRASE='choose-a-strong-passphrase' \
  java -jar store-server.jar \
    --data-dir=/tmp/keygen-only \
    --key-file=./keys/store-1/node.key \
    --port=0 &   # port 0 = ephemeral; kill once .pub appears
```

For Kubernetes, deliver the keys via `kubectl create secret generic onde-store-keys
--from-file=./keys/`. For Docker Compose, mount the per-node keys directory read-only
into the container.

### Option B — PKCS#11 hardware-backed key (recommended for production)

Wire the four PKCS#11 CLI flags to load the identity from an HSM (SoftHSM2 for dev,
AWS CloudHSM / Thales / Utimaco for prod):

```
--pkcs11-library=/opt/cloudhsm/lib/libcloudhsm_pkcs11.so
--pkcs11-slot=0
--pkcs11-alias=onde-store-key
--pkcs11-pin-env=HSM_PIN          # the env var name; the PIN is never on the command line
```

When `--pkcs11-library` is set, `--key-file` is ignored — the private scalar never
leaves the HSM. See [`docs/pkcs11-setup.md`](pkcs11-setup.md) for the SoftHSM2 (dev)
and AWS CloudHSM (prod) walkthroughs.

### Inter-node mTLS trust

Inter-node and client gRPC use mTLS (D46). Each node generates a self-signed X.509
certificate at boot (`io.onde.store.crypto.NodeCertManager`) and the cluster
establishes peer trust on first contact via the **Trust-On-First-Connect** policy
(`TrustOnFirstConnectPolicy`, see
[`store-server/.../crypto/`](../store-server/src/main/java/io/onde/store/crypto/)). The
trust log is persisted under `<data-dir>/trust/`. **No external PKI is required at
v0.1.0**; bring-your-own-CA support is post-v0.1.0.

When `--tls=false` (the docker-compose default), nodes accept plaintext gRPC. Use that
mode only for laptops and demos.

---

## Phase 3 — Configuration

There is **no `store.yaml` loader at v0.1.0**. All runtime config flows from CLI flags
to `OndeNodeMain` and from environment variables consumed by the entrypoint
([`deploy/docker/entrypoint.sh`](../deploy/docker/entrypoint.sh)). The Helm chart's
`store.yaml` ConfigMap is forward-compatible scaffolding for the loader landing in a
later prompt; today only the Helm `values.yaml` knobs that map to env vars take effect.

### CLI flags accepted by `OndeNodeMain`

| Flag                       | Default                       | Notes |
|----------------------------|-------------------------------|-------|
| `--port=<int>`             | `7000`                        | TCP port for gRPC client + replication. `0` = auto-assign (test only). |
| `--data-dir=<path>`        | **required**                  | Segment + CAS root. Entrypoint defaults to `/var/onde` via `ONDE_STORE_DATA_DIR`. |
| `--node-id=<string>`       | `node-0`                      | Heartbeat / replication identity. **Must be unique per node.** |
| `--producer-id=<string>`   | `default`                     | Single-producer name (multi-producer routing post-v0.1.0). |
| `--shard-id=<int>`         | `0`                           | Shard within `--producer-id`. |
| `--key-file=<path>`        | `$HOME/.onde/node.key`        | Encrypted PKCS#8 PEM; created on first boot if absent. |
| `--tls=<bool>`             | `false`                       | `true` enables mTLS (production). Entrypoint defaults to `true`. |
| `--license-key=<value>`    | (env var)                     | Wins over `STORE_LICENSE_KEY`. Avoid passing on the CLI in production. |
| `--pkcs11-library=<path>`  | unset                         | Opt into HSM-backed signing. Mutually exclusive with `--key-file`. |
| `--pkcs11-slot=<int>`      | `0`                           | Slot id within the PKCS#11 library. |
| `--pkcs11-alias=<string>`  | required with `--pkcs11-library` | `CKA_LABEL` of the private key on the token. |
| `--pkcs11-pin-env=<name>`  | `ONDE_PKCS11_PIN`             | Env var name holding the user PIN. The PIN itself never appears on the CLI. |

The full source of truth is the Javadoc on
[`OndeNodeMain`](../store-server/src/main/java/io/onde/store/OndeNodeMain.java).

### Environment variables consumed by the Docker entrypoint

| Variable                  | Default       | Mapped flag             |
|---------------------------|---------------|-------------------------|
| `STORE_LICENSE_KEY`       | (none — fatal)| `--license-key=`        |
| `ONDE_STORE_DATA_DIR`     | `/var/onde`   | `--data-dir=`           |
| `ONDE_STORE_PORT`         | `7000`        | `--port=`               |
| `ONDE_STORE_NODE_ID`      | `node-0`      | `--node-id=`            |
| `ONDE_STORE_PRODUCER_ID`  | `default`     | `--producer-id=`        |
| `ONDE_STORE_SHARD_ID`     | `0`           | `--shard-id=`           |
| `ONDE_STORE_TLS`          | `true`        | `--tls=`                |
| `ONDE_KEY_PASSPHRASE`     | (prompted)    | passphrase for `--key-file` |
| `ONDE_PKCS11_PIN`         | (none)        | resolved when `--pkcs11-pin-env=ONDE_PKCS11_PIN` |

### Config knobs surfaced through code, not flags (v0.1.0)

The following defaults are baked into `OndeNodeServerConfig` and require a code-level
override (or wait for the YAML loader). They are listed here so operators know what's
in effect, not because they need to change them:

| Field (record component)         | Default                                | Source |
|----------------------------------|----------------------------------------|--------|
| `segmentSize`                    | `ProducerContext.DEFAULT_SEGMENT_SIZE` | `OndeNodeMain` |
| `segmentMaxBytes`                | `134_217_728` (128 MiB)                | D43.1 / D43.2 |
| `segmentRotationUtcHour`         | `0` (UTC midnight)                     | D43.1 / D43.2 |
| `timeAnchoring.enabled`          | `true`                                 | D50.7 / 09.07.1.2 |
| `timeAnchoring.endpoints`        | FreeTSA primary + DigiCert fallback    | `OndeNodeServerConfig.defaultBundledTimeAnchoring()` |
| `timeAnchoring.cadence`          | `Duration.ofHours(24)`                 | D50.7 |
| `timeAnchoring.redundancy`       | `1`                                    | D50.7 |
| `tlsConfig` (when `--tls=true`)  | `TlsConfig.builder("default-cluster")` | D46 |

> **Why no YAML loader yet?** v0.1.0 ships the smallest viable surface. The 08.01
> private-delivery work proved the binary boots from CLI flags + env vars; the YAML
> loader (and the richer config schema the original 08.02 prompt template anticipated
> — `cluster.peers`, `replication.mode`, `phi_accrual.threshold`, `rocksdb.*`,
> `chronicle.*`, `client_auth: REQUIRED`, etc.) lands once the operator-facing surface
> stabilises. Operators who need those knobs today should contact support.

---

## Phase 4 — Docker Compose (single-host, dev / pilot)

The shipped artifact [`deploy/docker-compose.yml`](../deploy/docker-compose.yml) brings
up a 3-node cluster on a single Linux host. Convenient for laptops, demos, and pilot
kick-offs. **Not for production** — all three "nodes" share one disk failure domain
and contend for the same CPU/RAM.

```
docker load -i onde-store-0.1.0.tar.gz
export STORE_LICENSE_KEY="$(cat license-key.jwt)"
docker compose -f deploy/docker-compose.yml up -d
docker compose -f deploy/docker-compose.yml logs -f
```

Each node persists `/var/onde` to a named docker volume (`store-1-data`,
`store-2-data`, `store-3-data`). gRPC ports `7001..7003` are exposed on the host;
metrics ports `9091..9093` are reserved (no listener at v0.1.0 — see Phase 1).

The compose file sets `ONDE_STORE_TLS: "false"` for laptop convenience. Add
`ONDE_KEY_PASSPHRASE` to each service's `environment:` block (or use a `.env` file
referenced via `env_file:`) before flipping TLS on.

Single-host limitations:

- All three nodes share one disk's failure domain — a disk failure takes the whole
  cluster down. Fine for testing config; not production.
- Network is a Docker bridge; latency profile differs from cross-host.
- Resource competition between nodes — under load they contend for the same CPU/RAM.

> **Production note** — `docker-compose` is not a multi-machine orchestrator. Use the
> Helm chart or the systemd unit for multi-host clusters.

---

## Phase 5 — Kubernetes (Helm chart)

The shipped chart at [`deploy/helm/onde-store/`](../deploy/helm/onde-store/) is a
`StatefulSet`, a headless `Service`, a `ConfigMap`, and per-pod
`volumeClaimTemplates`. Ingress, HPA, and PDB are deliberately deferred — they
land once the operator-driven Kubernetes spec stabilises.

> **LAUNCH.07 Gap 7.1 — fixed.** Pre-launch the chart used an `emptyDir`
> volume regardless of `persistence` values, which silently destroyed the
> chain on pod restart. The chart now wires a real PVC per pod via
> `volumeClaimTemplates`; `persistence.size` and `persistence.storageClass`
> from `values.yaml` take effect. Pod replacement (drain, version upgrade,
> OOM kill) preserves the per-node chain state.

```bash
# 1. Pre-create the license-key secret
kubectl create secret generic onde-store-license \
  --namespace onde --create-namespace \
  --from-literal=license-key="$(cat license-key.jwt)"

# 2. Pre-load the image into every node (or push to your private registry and override
#    image.repository in your values override)
docker load -i onde-store-0.1.0.tar.gz

# 3. Install
helm install onde-store deploy/helm/onde-store \
  --namespace onde \
  --set image.tag=0.1.0
```

The most-tuned values (full list in
[`values.yaml`](../deploy/helm/onde-store/values.yaml)):

| Key                       | Default               | Notes                                              |
|---------------------------|-----------------------|----------------------------------------------------|
| `replicaCount`            | `3`                   | Smallest production-recommended size               |
| `image.repository`        | `onde-store`          | Override to your private registry                  |
| `licenseKeySecret.name`   | `onde-store-license`  | Secret holding the customer JWT                    |
| `licenseKeySecret.key`    | `license-key`         | Key within that secret                             |
| `tls.enabled`             | `true`                | mTLS on inter-node + client gRPC                   |
| `persistence.size`        | `100Gi`               | Per-pod PVC size                                   |
| `telemetry.enabled`       | `false`               | Default-disabled per 08.01 Phase 6                 |
| `resources.requests.cpu`  | `1`                   | Sized for ~10k events/sec pilot                    |
| `resources.limits.memory` | `4Gi`                 | Raise to `8Gi` if you see `OOMKilled`              |

### Anti-affinity and PDB (operator overrides)

The shipped chart's `StatefulSet` does **not** include pod anti-affinity by default —
operators are expected to add it via `--set affinity=...` or a values override. Sample:

```yaml
affinity:
  podAntiAffinity:
    requiredDuringSchedulingIgnoredDuringExecution:
      - labelSelector:
          matchLabels:
            app.kubernetes.io/name: onde-store
        topologyKey: kubernetes.io/hostname
```

The same applies to `PodDisruptionBudget` — add one with `minAvailable: 2` so
`kubectl drain` cannot evict a quorum-breaking number of pods at once. Both land as
chart defaults in a future release.

> **Why StatefulSet?** Onde Store is stateful per pod: each replica owns
> its own chain segments, RocksDB column families, signing key, and TOFC
> trust log. The StatefulSet shape gives stable network identities
> (`onde-store-0`, `onde-store-1`, …) that match `ONDE_STORE_NODE_ID`
> via the downward API, and stable per-pod PVCs that survive pod
> replacement. The headless `Service` (`clusterIP: None`) backs
> peer-to-peer DNS resolution required for replication. Customers running
> multi-AZ should add the anti-affinity rule above to ensure pods land on
> different nodes.

---

## Phase 6 — Bare-metal (systemd)

The shipped unit file [`deploy/systemd/onde-store.service`](../deploy/systemd/onde-store.service)
runs one Store node per host. Replicate the file (and its `EnvironmentFile`) on each of
your three hosts.

```bash
# Per host
sudo install -m 0644 deploy/systemd/onde-store.service \
  /etc/systemd/system/onde-store.service
sudo install -d -o onde -g onde /var/onde
sudo install -d -o onde -g onde /opt/onde-store
sudo install -m 0644 store-server-0.1.0.jar /opt/onde-store/
sudo install -d -o onde -g onde /opt/onde-store/lib && \
  sudo cp -r lib/* /opt/onde-store/lib/

# /etc/onde-store/onde-store.env  (mode 0640, owned by onde:onde)
cat <<'EOF' | sudo install -m 0640 -o onde -g onde /dev/stdin /etc/onde-store/onde-store.env
STORE_LICENSE_KEY=<paste customer-issued JWT here>
ONDE_STORE_NODE_ID=store-1
ONDE_STORE_PORT=7000
ONDE_STORE_TLS=true
ONDE_KEY_PASSPHRASE=<choose a strong passphrase>
EOF

sudo systemctl daemon-reload
sudo systemctl enable --now onde-store.service
journalctl -u onde-store.service -f
```

Hardening defaults baked into the unit (`NoNewPrivileges`, `ProtectSystem=strict`,
`PrivateTmp`, `ProtectKernelTunables`, etc.) should not be relaxed without operator
review — Store handles customer cryptographic material, so the ambient capability
surface is locked down.

---

## Phase 7 — Validation

Run these checks **in order** after the cluster boots. Each builds on the previous;
stop at the first failure and consult Phase 9.

### 1. Process is up and license verified

Every node logs the following at startup:

```
[license] verified: customer=<id>, tier=<tier>, expires_at=<RFC3339>
[telemetry] disabled (opt-in via store.yaml, see 08.02 deploy guide).
[onde] node store-1 listening on :7000 (data=/var/onde, producer=default/0)
```

The `[license] verified` line is the canonical proof the binary cleared the gate.
Absence of these lines (or a `FATAL: ...` line above them) means the node bailed —
exit code `2` indicates license failure.

```bash
# Kubernetes
kubectl -n onde get pods -l app.kubernetes.io/name=onde-store
kubectl -n onde logs -l app.kubernetes.io/name=onde-store --tail=20

# Docker Compose
docker compose -f deploy/docker-compose.yml ps
docker compose -f deploy/docker-compose.yml logs --tail=20

# systemd
systemctl status onde-store.service
journalctl -u onde-store.service -n 20
```

Expected: 3 pods/containers/units running, each with a `[license] verified` line.

### 2. gRPC port answers

```bash
for n in 1 2 3; do
  echo "--- store-$n ---"
  nc -vz store-$n.internal 7000   # or the per-host published port for compose
done
```

A `succeeded` response confirms the gRPC server is bound. Connection refusal means
the process crashed after the license check (most likely a key-file or data-dir
permission problem — check the logs).

### 3. mTLS handshake (only if `--tls=true`)

```bash
openssl s_client -connect store-1.internal:7000 -showcerts </dev/null 2>&1 | \
  openssl x509 -noout -subject -issuer -dates
```

Expected: a self-signed certificate issued by the node itself (subject == issuer ==
`CN=onde-node-<short-fingerprint>`), valid for the chart-default lifetime. The first
three connections from peer nodes record the certificate in the local trust log via
the Trust-On-First-Connect policy.

### 4. Write a test event from the SDK

```java
OndeClient client = OndeClient.builder()
    .clusterEndpoints(List.of(
        "store-1.internal:7000",
        "store-2.internal:7000",
        "store-3.internal:7000"))
    .tlsConfig(/* mTLS context built from your chosen trust store */)
    .build();

OndeEvent event = client.producer("test-validation")
    .write()
    .payload("hello".getBytes())
    .send();

System.out.println("Wrote: " + event.hash());
```

`send()` must complete within the configured timeout. If it hangs, sync replication is
failing — inspect the active-set metrics on each node (next step).

### 5. Cluster active-set metrics

The metrics live in the in-process `MeterRegistry`; export them via your own scraper
or, for a quick check, attach `jconsole` / `jcmd` to read the gauges directly:

| Metric                             | Healthy steady state |
|------------------------------------|----------------------|
| `onde.cluster.active_set_size`     | `3`                  |
| `onde.cluster.healthy_backup_count`| `2` on the leader    |
| `onde.cluster.fenced_nodes_count`  | `0`                  |
| `onde.cluster.replication_streams` | `2` on the leader    |
| `onde.node.health_mode`            | `0` (healthy)        |

The full metrics catalog is in [`docs/observability/metrics.md`](observability/metrics.md).

### 6. Tolerate one-node loss

```bash
kubectl -n onde delete pod onde-store-1                   # Kubernetes
# OR
docker compose -f deploy/docker-compose.yml stop onde-store-2   # Docker
# OR
sudo systemctl stop onde-store.service                    # systemd (on one host)
```

Re-run the SDK write — it must succeed (the cluster tolerates one-node loss). The
remaining two nodes will fence the absent one and continue serving writes.

### 7. Recovery on rejoin

Restart the stopped node. Expected:

- `onde.cluster.active_set_size` returns to `3` within a few seconds
- `onde.cluster.fenced_nodes_count` returns to `0`
- The rejoined node catches up via streaming replication; segment files appear under
  its `/var/onde`

---

## Phase 8 — Client connection

Customer applications connect using the SDK:

```java
OndeClient client = OndeClient.builder()
    .clusterEndpoints(List.of(
        "store-1.internal:7000",
        "store-2.internal:7000",
        "store-3.internal:7000"))
    .tlsConfig(/* mTLS context */)
    .build();
```

Client behaviour:

- Connects to any node; gets routed to the active leader for writes
- Automatic failover if the connected node becomes unreachable
- Sync writes wait for replication acknowledgement from the active set
- Reads served from the connected node by default

For SDK API contracts see the `onde-sdk-java` README and
[`docs/api-classification-FINAL.md`](api-classification-FINAL.md).

### Telemetry opt-in

Telemetry is **off by default** (08.01 Phase 6). To opt in (recommended for licensed
customers — it powers the deployment-scale audit Aryamind needs for renewal):

- Helm: `--set telemetry.enabled=true`
- Other paths: post-v0.1.0 (the runtime currently always boots with telemetry off
  pending the YAML loader; the `[telemetry] disabled (opt-in via store.yaml...)` log
  line is your confirmation).

---

## Phase 9 — Common deployment failures

| Symptom                                          | Likely cause                                                  | Resolution |
|--------------------------------------------------|---------------------------------------------------------------|------------|
| Process exits with code `2` immediately          | Missing / malformed / expired `STORE_LICENSE_KEY`             | Inspect the `FATAL: ...` log line; contact `support@onde.io` for a replacement. |
| `IllegalArgumentException: --data-dir is required` | Entrypoint env var unset and CLI flag not provided           | Set `ONDE_STORE_DATA_DIR` or pass `--data-dir=/var/onde` explicitly. |
| Process exits asking for a passphrase            | `ONDE_KEY_PASSPHRASE` unset and no controlling TTY            | Set the env var in the orchestrator's secret store before launch. |
| Cluster peers can't see each other               | Inter-node port `7000` blocked by a security group / firewall | `nc -vz <peer>:7000` from each node; open the port; recheck `onde.cluster.active_set_size`. |
| mTLS handshake fails between nodes               | Trust log out of sync (e.g. one node was reinstalled)         | Delete `<data-dir>/trust/` on the affected node and let TOFC re-establish trust. |
| Replication lag growing without bound            | Slow disk on one node, or sustained network latency           | Check disk write latency on the lagging node; check the `onde_replication_lag_seconds` metric (see `deploy/observability/prometheus-rules.yaml`). |
| `OOMKilled` in Kubernetes                        | `resources.limits.memory` too low for sustained workload      | Raise to `8Gi` or higher in your values override. |
| RocksDB compaction stalling                      | Disk full (`OndeStoreDiskUsageCritical` alert fires at 95%)   | Free disk; expand the PVC; segment rotation lives in 12-08.03 (operations runbook). |
| Node never becomes leader; logs show clock skew  | NTP not running, or out of sync with peers                    | Verify `chronyc tracking` shows offset < 100 ms; restart `chronyd`. |
| TSA requests fail at boot                        | Egress to `freetsa.org` / `timestamp.digicert.com` blocked    | Allow HTTPS egress to those hosts, or override the bundled TSA list (post-v0.1.0). |

For each, the operations runbook ([`docs/operations.md`](operations.md)) carries the
detailed incident-response procedures.

---

## See also

- [`deploy/README.md`](../deploy/README.md) — artifact inventory + quick-start commands
- [`docs/operations.md`](operations.md) — day-2 operations runbook (incidents, restarts,
  rebuilds, key rotation)
- [`docs/observability/metrics.md`](observability/metrics.md) — actual metrics emitted
  by `0.1.0`
- [`docs/pkcs11-setup.md`](pkcs11-setup.md) — SoftHSM2 (dev) and AWS CloudHSM (prod)
  walkthroughs for hardware-backed signing
- [`deploy/observability/prometheus-rules.yaml`](../deploy/observability/prometheus-rules.yaml)
  — sample alert rules
