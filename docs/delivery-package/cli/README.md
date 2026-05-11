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
gpg --keyserver keys.openpgp.org --recv-keys 4E31F70388F04EA8

# Confirm the full fingerprint matches:
#   92A0 F90D EC2F 81A2 58D2  5751 4E31 F703 88F0 4EA8
gpg --fingerprint 4E31F70388F04EA8

# Verify the detached signature against the jar.
gpg --verify onde-cli-{version}.jar.asc onde-cli-{version}.jar
```

The expected fingerprint for the Aryamind release key is recorded in
`../SIGNING_KEY.txt` at the root of this delivery package, and is also
published in the public Onde technical spec §10.4 plus
[`onde-protocol/docs/release-gpg-key.md`](https://github.com/aryamind-tech/onde-protocol/blob/main/docs/release-gpg-key.md).
All three sources MUST agree — if they do not, stop and contact Aryamind
support at `support@onde.io` before proceeding.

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
