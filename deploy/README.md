# Onde Store — Deployment Artifacts

This directory ships the v0.1.0 deployment surface for Onde Store
(prompt 08.01 Phase 4). All three deployment paths consume the same
private Docker image (`onde-store:0.1.0`) and require a customer-issued
license-key JWT in the `STORE_LICENSE_KEY` environment variable.

## Layout

```
deploy/
├── README.md               <- this file
├── docker/
│   ├── Dockerfile          <- build recipe (consumed by .github/workflows/build-store.yml)
│   └── entrypoint.sh       <- env-driven java -jar wrapper
├── docker-compose.yml      <- 3-node single-machine cluster (dev / pilot)
├── helm/
│   └── onde-store/         <- Helm chart (StatefulSet + per-pod PVC, Service, ConfigMap)
├── observability/
│   └── prometheus-rules.yaml <- replication-lag, disk-usage, node-down alerts
└── systemd/
    └── onde-store.service  <- bare-metal unit file
```

## Helm chart (`helm/onde-store/`)

Minimal v0.1.0 chart. Skips ingress / HPA / PDB on purpose — those land
in 08.02 once the operator-driven Kubernetes spec stabilises.

```
# 1. Pre-create the license-key secret
kubectl create secret generic onde-store-license \
  --from-literal=license-key="$(cat license-key.jwt)"

# 2. Pre-load the Channel-B image into every node (or push to GHCR
#    and override `image.repository` in your values.yaml override)
docker load -i onde-store-0.1.0.tar.gz

# 3. Install
helm install onde-store deploy/helm/onde-store \
  --namespace onde \
  --create-namespace \
  --set image.tag=0.1.0
```

Tunable knobs (see `helm/onde-store/values.yaml` for the full list):

| Key                      | Default                                  | Notes                                              |
|--------------------------|------------------------------------------|----------------------------------------------------|
| `replicaCount`           | `3`                                      | Smallest production-recommended cluster size       |
| `image.repository`       | `onde-store`                             | Override to your private registry once GHCR is on  |
| `licenseKeySecret.name`  | `onde-store-license`                     | Secret holding the customer JWT                    |
| `telemetry.enabled`      | `false`                                  | Default-disabled per 08.01 Phase 6                 |
| `tls.enabled`            | `true`                                   | gRPC inter-node + client TLS                       |
| `persistence.size`       | `100Gi`                                  | RocksDB + segment files                            |

## docker-compose (`docker-compose.yml`)

3-node cluster on a single Linux host. Convenient for laptops, demo
environments, and pilot kick-offs.

```
docker load -i onde-store-0.1.0.tar.gz
export STORE_LICENSE_KEY="$(cat license-key.jwt)"
docker compose -f deploy/docker-compose.yml up -d
docker compose -f deploy/docker-compose.yml logs -f
```

Each node persists its `/var/onde` to a named docker volume
(`store-1-data`, `store-2-data`, `store-3-data`). gRPC ports 7001..7003
are exposed on the host; metrics ports 9091..9093 ditto.

> Production note — `docker-compose` is not a multi-machine orchestrator.
> Use the Helm chart or the systemd unit for multi-host clusters.

## systemd (`systemd/onde-store.service`)

Bare-metal one-unit-per-node deployment. The unit reads runtime config
from `/etc/onde-store/onde-store.env`:

```
# /etc/onde-store/onde-store.env  (mode 0640, owned by onde:onde)
STORE_LICENSE_KEY=<paste customer-issued JWT here>
ONDE_STORE_NODE_ID=store-1
ONDE_STORE_PORT=7000
ONDE_STORE_TLS=true
```

Install:

```
sudo install -m 0644 deploy/systemd/onde-store.service \
  /etc/systemd/system/onde-store.service
sudo install -d -o onde -g onde /var/onde
sudo systemctl daemon-reload
sudo systemctl enable --now onde-store.service
journalctl -u onde-store.service -f
```

Hardening defaults (`NoNewPrivileges`, `ProtectSystem=strict`,
`PrivateTmp`, etc.) are baked into the unit file and should not be
relaxed without operator review.

## Observability (`observability/prometheus-rules.yaml`)

Replication-lag, disk-usage, node-down, CPU-high rules ready to drop
into a Prometheus `rule_files:` entry or wrap in a `PrometheusRule`
CRD. Threshold tuning belongs to the operations runbook delivered by
12-08.03; reference Grafana dashboards land in 13-08.04.

## Acceptance pointers (08.01)

- `docker compose up` brings up a 3-node cluster on a fresh Linux host.
- `helm install` deploys a 3-pod Deployment in a fresh namespace.
- The image refuses to start without `STORE_LICENSE_KEY` (08.01 Phase 3).
- The deployment archive ships every artefact in this directory plus
  the SBOM + cosign signature produced by `.github/workflows/build-store.yml`.
