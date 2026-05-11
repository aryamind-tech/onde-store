# EXECUTION_NOTES — Onde Store private delivery (08.01)

This file lists the **operator manual actions** that the 08.01 prompt
intentionally did not automate. The code in this repo lays the rails;
each item below is a real-world step that must be performed by a
human (or a follow-up automation prompt) before customers can deploy
Onde Store.

> Companion to the witness-server `EXECUTION_NOTES.md` shipped by
> 07.02 — the two prompts share most operational infrastructure
> (private GHCR org, cosign signing key, license-issuance keypair).
> Where an action is already documented in the witness file, this
> file links to it rather than duplicating.

---

## 1. License-issuance public key replacement

- **What**: Replace the placeholder PEM at
  `store-server/src/main/resources/license/license-public-key.pem`
  with the production Aryamind license-issuance public key before
  building any customer-facing image.
- **Why**: The bundled placeholder is a 2048-bit RSA key generated
  for the source tree only. Building the Docker image with the
  placeholder ships an image that any developer with the matching
  private key (i.e. nobody outside this repo) could mint license
  keys for.
- **How**:
  1. Pull `license-issuance / public` from the 1Password vault
     `Onde Release Keys`.
  2. Overwrite the PEM file byte-for-byte.
  3. Verify the SHA-256 matches the published fingerprint at
     `https://onde.io/keys/license.pub.sha256` (one-time publishing
     step described in the witness `EXECUTION_NOTES.md`).
  4. Re-run `mvn -DskipTests package` and rebuild the Docker image.
- **Cross-link**: The same PEM is bundled byte-for-byte in
  `witness-server/src/main/resources/license/license-public-key.pem`
  in the onde-witness repo. Both must be replaced together.

## 2. cosign release-signing keypair

- **What**: Bind the `COSIGN_PRIVATE_KEY` and `COSIGN_PASSWORD`
  secrets in the onde-store GitHub repository settings.
- **Why**: `.github/workflows/build-store.yml` skips the signing
  step (with a `::warning::`) when these secrets are unset, so the
  image artefact ships unsigned and the customer cannot verify it.
- **How**: Reuse the witness-server cosign keypair — it covers all
  Aryamind commercial container images. Procedure documented once
  in the witness `EXECUTION_NOTES.md`.

## 3. Private GHCR org provisioning

- **What**: Create the `aryamind-private` GHCR org, provision a
  per-customer team, and bind a `GHCR_PAT` secret in this repo.
- **Why**: The `push_to_ghcr` workflow input flag in
  `.github/workflows/build-store.yml` is hard-disabled by default
  precisely because the org does not exist yet. Flipping it without
  the org provisioned will fail the workflow.
- **How**: Reuse the witness-server provisioning procedure —
  `aryamind-private` is one org per Aryamind, not one per product.
  Add `onde-store` as a new private package under that same org.

## 4. Channel B (signed tar) release storage

- **What**: Decide where the
  `onde-store-${VERSION}.tar.gz` + `.sha256` + cosign artefacts
  live for customer download.
- **Why**: GitHub Actions artefacts expire after 90 days and are
  only accessible to repo collaborators. Customers need a stable URL
  (S3 bucket with signed URLs, customer portal, etc.).
- **How**: Provision a private S3 bucket
  (`s3://aryamind-store-releases/v0.1.0/...`) and update the
  customer-onboarding handbook (10-10.04) with the canonical pull
  URL. Out of scope for this prompt.

## 5. Customer Helm install testing

- **What**: Bring up a fresh 3-node Kubernetes cluster, helm-install
  `deploy/helm/onde-store`, and exercise the basic write-read path
  end-to-end (08.01 acceptance criterion #4).
- **Why**: The Helm chart is template-only in this prompt — no actual
  cluster deployment was performed. The first real customer install
  is the smoke test for any chart bugs.
- **How**: Tracked under the 08.02 deployment-guide prompt
  (11-08.02). Until that lands, treat the chart as "compiles via
  `helm lint`" only.

## 6. Telemetry endpoint provisioning

- **What**: Stand up the
  `https://telemetry.aryamind.ma/v1/store` endpoint that the
  default `StoreTelemetryConfig` points at.
- **Why**: The default-disabled posture means no Store currently
  reaches the endpoint, but the moment a customer opts in via
  Helm `--set telemetry.enabled=true` the requests land in /dev/null
  unless the endpoint exists.
- **How**: Same backend as the Witness telemetry sink — both ingest
  paths land in the same Aryamind audit-clause datastore. The Witness
  `EXECUTION_NOTES.md` already tracks the provisioning task; mark
  Store as a second consumer when the endpoint is built.

## 7. Customer onboarding to image access

- **What**: Per-customer GitHub team membership + license-key
  issuance.
- **Why**: A customer cannot deploy Store without (a) a JWT signed
  by the production license-issuance private key and (b) read
  access to the `aryamind-private/onde-store` private package.
- **How**: Documented end-to-end in 10-10.04 (customer onboarding
  playbook). 08.01 acceptance criterion: a new customer onboarded
  in under 30 minutes following that procedure.

---

## Inventory of code-level placeholders that remain in the source tree

| Placeholder                                                                  | Replaced by (action)                          |
|------------------------------------------------------------------------------|-----------------------------------------------|
| `store-server/src/main/resources/license/license-public-key.pem`             | §1 above                                      |
| `secrets.COSIGN_PRIVATE_KEY` / `secrets.COSIGN_PASSWORD` in the workflow     | §2 above                                      |
| `aryamind-private/onde-store` GHCR ref in the workflow                       | §3 above                                      |
| `https://telemetry.aryamind.ma/v1/store` endpoint default                    | §6 above                                      |
| `https://onde.io/keys/license.pub.sha256` published fingerprint URL          | One-time publishing in witness EXECUTION_NOTES |

## Out of scope for 08.01

Per the prompt, the following are explicitly deferred:

- Public Docker Hub publishing (deferred indefinitely — strategy lock).
- Maven Central publication of any commercial module.
- Multi-region Store deployments (post-MVP).
- Multi-architecture images (amd64 only for MVP).
- Onde Cloud (managed Store SaaS) — post-MVP.
- A Kubernetes Operator for Store — post-MVP, customer-driven.
- Reference Grafana dashboards (deferred to 13-08.04).
- Real cluster deployment / Helm install testing (deferred to 11-08.02).
