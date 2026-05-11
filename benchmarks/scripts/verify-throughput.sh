#!/usr/bin/env bash
#
# verify-throughput.sh — Onde Verify CLI throughput benchmark.
#
# Generates a fixed corpus of .owp files, runs the verify CLI over
# them, and emits a v1 results envelope. CPU-bound; pin to one core
# for the baseline number with `taskset -c 0`.
#
# Required: docker, jq, awk
# Optional env:
#   VERIFY_IMAGE                default: ghcr.io/aryamind-tech/onde-verify:0.1.0-SNAPSHOT
#   FILE_COUNT                  default: 100
#   EVENTS_PER_FILE             default: 1000
#   RESULTS_DIR                 default: ./benchmarks/results

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BENCH_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
CONFIG_FILE="${BENCH_DIR}/configs/verify-throughput.yaml"

RESULTS_DIR="${RESULTS_DIR:-${BENCH_DIR}/results}"
FILE_COUNT="${FILE_COUNT:-100}"
EVENTS_PER_FILE="${EVENTS_PER_FILE:-1000}"
VERIFY_IMAGE="${VERIFY_IMAGE:-ghcr.io/aryamind-tech/onde-verify:0.1.0-SNAPSHOT}"

mkdir -p "${RESULTS_DIR}"
FIXTURE_DIR="$(mktemp -d -t verify-bench-XXXXXX)"
trap 'rm -rf "${FIXTURE_DIR}"' EXIT

for cmd in docker jq awk; do
    if ! command -v "${cmd}" >/dev/null 2>&1; then
        echo "missing required command: ${cmd}" >&2
        exit 2
    fi
done

echo "[verify-throughput] config: ${CONFIG_FILE}"
echo "[verify-throughput] generating ${FILE_COUNT} fixture .owp files..."

docker run --rm \
    -v "${FIXTURE_DIR}:/out" \
    -e ONDE_FIXTURE_FILE_COUNT="${FILE_COUNT}" \
    -e ONDE_FIXTURE_EVENTS_PER_FILE="${EVENTS_PER_FILE}" \
    "${VERIFY_IMAGE}" \
    onde-fixture-gen --out /out

start_ns=$(date +%s%N)

failures=0
verified=0
docker run --rm \
    -v "${FIXTURE_DIR}:/in:ro" \
    "${VERIFY_IMAGE}" \
    sh -c 'for f in /in/*.owp; do onde verify "$f" || exit 1; done' \
    && verified="${FILE_COUNT}" \
    || failures=$((FILE_COUNT - verified))

end_ns=$(date +%s%N)
elapsed_ms=$(( (end_ns - start_ns) / 1000000 ))
elapsed_s=$(awk -v ms="${elapsed_ms}" 'BEGIN { printf "%.3f", ms/1000.0 }')
files_per_second=$(awk -v c="${verified}" -v s="${elapsed_s}" \
    'BEGIN { if (s == 0) print 0; else printf "%.2f", c/s }')
events_per_second=$(awk -v c="${verified}" -v e="${EVENTS_PER_FILE}" -v s="${elapsed_s}" \
    'BEGIN { if (s == 0) print 0; else printf "%.2f", (c*e)/s }')

git_commit=$(git -C "${BENCH_DIR}/.." rev-parse HEAD 2>/dev/null || echo "unknown")
timestamp=$(date -u +"%Y-%m-%dT%H:%M:%SZ")
out_file="${RESULTS_DIR}/${timestamp//[:]/-}-verify-throughput.json"

jq -n \
    --arg ts "${timestamp}" \
    --arg commit "${git_commit}" \
    --arg cpu "$(uname -p 2>/dev/null || echo unknown)" \
    --arg os "$(uname -sr)" \
    --argjson cpu_count "$(nproc 2>/dev/null || echo 0)" \
    --argjson mem_gb "$(awk '/MemTotal/ { printf "%d", $2 / 1024 / 1024 }' /proc/meminfo 2>/dev/null || echo 0)" \
    --argjson file_count "${FILE_COUNT}" \
    --argjson events_per_file "${EVENTS_PER_FILE}" \
    --argjson elapsed_ms "${elapsed_ms}" \
    --argjson files_per_second "${files_per_second}" \
    --argjson events_per_second "${events_per_second}" \
    --argjson failures "${failures}" \
    '{
        "$schema": "https://onde.io/benchmarks/schema/v1",
        version: "1",
        timestamp: $ts,
        git_commit: $commit,
        benchmark: "verify-throughput",
        category: "component",
        environment: {
            cpu_model: $cpu,
            cpu_count: $cpu_count,
            memory_gb: $mem_gb,
            os: $os,
            jvm: "container",
            node_count: 1,
            instance_type: "local-docker"
        },
        config: {
            file_count: $file_count,
            events_per_file: $events_per_file,
            threads: 1
        },
        results: {
            elapsed_ms: $elapsed_ms,
            files_per_second: $files_per_second,
            events_per_second: $events_per_second,
            failures: $failures
        },
        raw_artifacts: []
    }' >"${out_file}"

echo "[verify-throughput] wrote ${out_file}"
