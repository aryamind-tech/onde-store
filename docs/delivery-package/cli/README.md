# Onde CLI (onde-cli)

This directory contains the standalone Onde CLI jar plus its detached
PGP signature, shipped as part of your Store delivery package per
Onde technical spec §10.2.1 (D55, Channel 2).

## Verification

Before installing, verify the jar against the publicly-published
Aryamind release signing key. This step is **not optional** — anti-fraud
evidence infrastructure customers should verify their tooling integrity
on every install (see D55.3).

```bash
# Import the Aryamind release key (one-time setup).
gpg --keyserver keys.openpgp.org --recv-keys {ARYAMIND_SIGNING_KEY_FINGERPRINT}

# Verify the detached signature against the jar.
gpg --verify onde-cli-{version}.jar.asc onde-cli-{version}.jar
```

The expected fingerprint for the Aryamind release key is documented in
`../SIGNING_KEY.txt` at the root of this delivery package, and also in
the public Onde technical spec §10.4. The two MUST match — if they do
not, stop and contact Aryamind support before proceeding.

> **Note for packaging.** The `{ARYAMIND_SIGNING_KEY_FINGERPRINT}`
> placeholder is filled in at packaging time by the Store delivery
> pipeline (per 08.01). The current release-key fingerprint is recorded
> in `onde-protocol/docs/release-gpg-key.md`. Until the packaging
> pipeline is in place (08.01 productisation lands post-launch), the
> placeholder is documented so the template is unambiguous.

## Installation

For the canonical installation recipe (standalone jar, container-
embedded, or customer-internal Maven), see the `onde-cli` documentation:

- Aryamind documentation site: `docs.aryamind.ma/onde/cli`
- Or run the bundled jar directly:
  ```bash
  java -jar onde-cli-{version}.jar --help
  ```

The recommended channel for this delivery package's typical customer
profile (audit workstation, multi-cluster operator, air-gapped site) is
Channel 2 — installing the standalone jar from this `cli/` directory.
The full channel-selection matrix is in spec §10.2.1 / D55.2.

## Layout

```
cli/
├── README.md                       this file
├── onde-cli-{version}.jar          the standalone CLI (fat jar)
└── onde-cli-{version}.jar.asc      detached PGP signature
```

The jar and `.asc` are present in every delivery package; this README
is shipped alongside as inline customer guidance.
