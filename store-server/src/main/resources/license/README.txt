Bundled license-verification public key (08.01 Phase 3)
========================================================

`license-public-key.pem` in this directory is a PLACEHOLDER 2048-bit RSA
public key, generated for the source tree only. It MUST be replaced
before any production / customer image build.

Operator manual action — replace before release build:

    1. Retrieve the production Aryamind license-issuance public key from
       the Aryamind secret manager (1Password vault: "Onde Release Keys";
       item: "license-issuance / public").
    2. Overwrite this file (`store-server/src/main/resources/license/
       license-public-key.pem`) with the production PEM.
    3. Confirm the SHA-256 of the replaced file matches the published
       fingerprint at https://onde.io/keys/license.pub.sha256 (one-time
       publishing step described in EXECUTION_NOTES.md).
    4. Re-build the Docker image (`mvn -DskipTests package` +
       `docker build -f deploy/docker/Dockerfile .`).

The PRIVATE half of the license-issuance keypair never leaves the
Aryamind secret manager. Issuance signing happens off-image via the
internal `aryamind-license-issuer` tool — never by the Store node
itself.

Note (08.01 §"License key infrastructure"): Onde Store and Onde Witness
share the same JWT format and the same Aryamind license-issuance
keypair, but the issued `tier` claim namespaces them. A Witness pilot
license cannot run a Store node, and vice versa. The same PEM file is
therefore bundled byte-for-byte into both images at production build
time.
