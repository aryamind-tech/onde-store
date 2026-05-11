# Onde Store — Benchmarks

Component-level benchmarks for Onde Store. **Operator-run only**: these
scripts spin up containerised infrastructure via docker-compose and are
too expensive for CI-on-PR. The microbenchmark suite that runs on every
PR lives in [`onde-protocol/BENCHMARKS.md`](../../onde-protocol/BENCHMARKS.md).

## What's here

| Script                              | Config                                  | What it measures                              |
|-------------------------------------|-----------------------------------------|-----------------------------------------------|
| `scripts/store-write-throughput.sh` | `configs/store-write-throughput.yaml`   | Sustained writes/sec against a 3-node cluster |
| `scripts/verify-throughput.sh`      | `configs/verify-throughput.yaml`        | Verify CLI files/sec on a fixed corpus        |

## Running

```bash
# Defaults are conservative — see each script for env-var overrides.
./benchmarks/scripts/store-write-throughput.sh
./benchmarks/scripts/verify-throughput.sh
```

Required commands: `docker`, `docker compose v2`, `jq`, `curl`, `awk`.

Results land in `benchmarks/results/<timestamp>-<benchmark>.json`
following the envelope schema at
[`schema.json`](./schema.json).

## Don'ts

- Don't publish numbers from a developer laptop. Use a quiet, dedicated
  host with CPU frequency scaling disabled.
- Don't run the Witness benchmark on the same box as Kafka brokers —
  contention invalidates the numbers.
- Don't compare numbers across kernel versions or container runtimes.
- Don't extrapolate from a single run; aggregate at least 3.
