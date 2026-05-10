# PKCS#11 Setup Guide for Onde Store (D52)

This guide walks through wiring an Onde Store node to a PKCS#11 token so the node's
private signing key never leaves a tamper-resistant boundary. Two end-to-end paths are
covered: **SoftHSM2** for development and CI, and **AWS CloudHSM** as the canonical
production sample.

The decision record is `onde/docs/SPEC_DECISIONS.md` D52; the spec section is
`onde/docs/onde_technical_spec_v3.0.md` §6.5.

> **v0.1.0 surface.** At v0.1.0 the Store consumes its PKCS#11 settings as command-line
> flags on `OndeNodeMain` (matching the existing CLI-flag-driven config style for the
> single-node deployment). The YAML form documented in `deployment.md` is the intended
> v0.1.1 surface and parallels the Witness server's already-shipping YAML form. Both
> shapes invoke the same `NodeIdentity.loadFromPkcs11(...)` factory under the hood.

---

## Prerequisites (both paths)

- Onde Store built from `onde-store` 0.1.0-SNAPSHOT or later.
- The Store JVM must have read access to the vendor PKCS#11 shared library.
- The user PIN must be exposable as an environment variable to the Store process.

---

## Path A — SoftHSM2 (development / CI)

### 1. Install SoftHSM2

```bash
# Debian / Ubuntu
sudo apt-get install -y softhsm2

# Fedora / RHEL
sudo dnf install -y softhsm

# macOS (Homebrew)
brew install softhsm
```

### 2. Initialise a token

```bash
softhsm2-util --init-token --free \
  --label onde-store-dev \
  --so-pin 12345678 \
  --pin 1234

softhsm2-util --show-slots | grep -A 20 'onde-store-dev'
```

Note the `Slot N` line — that's the slot id you'll pass to `--pkcs11-slot`.

### 3. Generate the node key on the HSM

The Onde CLI handles on-HSM key generation:

```bash
export ONDE_PKCS11_PIN=1234
onde key gen --pkcs11 \
  --library=/usr/lib/softhsm/libsofthsm2.so \
  --slot=0 \
  --alias=onde-store-node-1
```

The command prints the public key + 32-byte SHA-256 fingerprint.

### 4. Launch the Store with PKCS#11 flags

```bash
export ONDE_PKCS11_PIN=1234
java -jar onde-store-server.jar \
  --data-dir=/var/lib/onde-store/data \
  --node-id=node-0 \
  --producer-id=default \
  --pkcs11-library=/usr/lib/softhsm/libsofthsm2.so \
  --pkcs11-slot=0 \
  --pkcs11-alias=onde-store-node-1 \
  --pkcs11-pin-env=ONDE_PKCS11_PIN
```

When the `--pkcs11-library` flag is set, the Store loads identity from the HSM; the
`--key-file` flag is ignored. The PIN is **never accepted on the command line** — the
flag carries the env var name, and the Store reads the PIN from `System.getenv(<name>)`
at startup. This keeps the PIN out of shell history, syslog, and process listings.

### 5. Verify the node is running

The startup log line `[onde] node node-0 listening on :7000 (data=...)` confirms the
identity was loaded and the gRPC server is bound. If anything in the PKCS#11 chain is
misconfigured (wrong slot, wrong alias, unset env var), the Store fails fast with a
clear `IllegalStateException` before the gRPC server starts accepting connections.

---

## Path B — AWS CloudHSM (production sample)

The Store-side flow mirrors the Witness flow (see `onde-witness/docs/pkcs11-setup.md`
§Path B for the cluster-provisioning steps); the only Store-specific difference is the
launch command.

### 1. Provision the cluster + client + key

Follow the AWS CloudHSM steps from the Witness setup guide:

1. Create the cluster, initialise it, set the Crypto Officer credentials.
2. Install the AWS CloudHSM client on each Store node host.
3. Activate the cluster (creates `/opt/cloudhsm/lib/libcloudhsm_pkcs11.so`).
4. Create a Crypto User per node (or one shared user, depending on your
   isolation requirements).
5. Run `onde key gen --pkcs11 --library=/opt/cloudhsm/lib/libcloudhsm_pkcs11.so
   --slot=0 --alias=onde-prod-store-node-N` to materialise the per-node key on the HSM.
   Capture the printed fingerprint — it goes into the node's trust store.

### 2. Source the PIN

CloudHSM expects the PIN in `<crypto-user>:<password>` form. Inject it via your
orchestrator's secrets mechanism (Kubernetes ExternalSecrets / ECS task definition
secrets / Secrets Manager → systemd `EnvironmentFile`).

### 3. Launch the Store

```bash
java -jar onde-store-server.jar \
  --data-dir=/var/lib/onde-store/data \
  --node-id=prod-node-1 \
  --producer-id=default \
  --tls=true \
  --pkcs11-library=/opt/cloudhsm/lib/libcloudhsm_pkcs11.so \
  --pkcs11-slot=0 \
  --pkcs11-alias=onde-prod-store-node-1 \
  --pkcs11-pin-env=ONDE_HSM_PIN
```

### 4. Operational notes

- **Per-event signing latency.** The Store signs every event. CloudHSM PKCS#11 sign
  operations are typically 5–15 ms per call; for high-throughput producers, profile end
  to end and consider whether your write-rate budget can absorb the latency. (The
  Witness signs once per `.owp` file rotation, so its latency budget is much larger;
  the Store's per-event budget is the binding constraint.)
- **Failover.** The CloudHSM client handles intra-cluster HSM failover automatically.
  Multi-region failover requires a per-region key with separate fingerprints, registered
  via the in-chain key-rotation lifecycle event (§3.7).
- **Key rotation.** Use `onde rotate-node-key` (T28 / D46 path) for the TLS cert
  rotation; signing-key rotation is a separate flow that requires regenerating on the
  HSM and emitting a `key.rotated` lifecycle event so historical chains remain
  verifiable under the previous public key.

---

## Other validated cloud HSMs

Same shape, only the `--pkcs11-library` path changes:

- **Google Cloud HSM** — install the GCP PKCS#11 plugin; library path is the plugin
  `.so`. PIN format is the GCP service account JSON sourced via `--pkcs11-pin-env`.
- **Azure Dedicated HSM** — install the Azure Dedicated HSM client; library path is the
  vendor library. PIN is the partition / user password per Azure docs.

On-prem HSMs (Thales / Entrust nShield, Utimaco, Yubico HSM) work via vendor PKCS#11
libraries but are not validated in v0.1.0 testing.

---

## Troubleshooting

**`Failed to load PKCS#11 node identity for alias 'X' on slot N`** — open the wrapped
cause: missing library (check the `--pkcs11-library` path), missing alias (run
`onde key info --pkcs11 --library=... --slot=N --alias=X` to confirm the key exists),
or rejected PIN (verify the env var named by `--pkcs11-pin-env` is populated).

**`--pkcs11-pin-env=ONDE_PKCS11_PIN is unset or empty`** — the env var is not in the
Store process environment. Check your unit file / Pod manifest / Docker `--env-file`.

**`--pkcs11-library requires --pkcs11-alias to identify the key`** — you supplied the
library path without an alias. Add `--pkcs11-alias=<your-key-label>`.

**Sign latency dominates write latency** — per-event HSM signing has a 5–50 ms floor
depending on your HSM. If your producer SLA cannot absorb this, you have two options:
(a) batch events and sign once per batch via a Compound event (T22), or (b) keep the
node-signing key on the HSM but use software signing for high-throughput producer keys
and reserve HSM signing for the lifecycle / chain-anchor events that audit cares about.

**`Failed to install SunPKCS11 provider`** — most often a transitive native-deps
problem. Run `ldd <library>` to inspect missing shared libraries; install the deps
your vendor PKCS#11 library requires (often `libcrypto.so`, `libnss3.so`, etc.).
