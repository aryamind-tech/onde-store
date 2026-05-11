#!/usr/bin/env bash
#
# store-write-throughput.sh — Onde Store write throughput benchmark.
#
# Spins up a 3-node Store cluster + loadgen client via docker-compose,
# runs a sustained write workload, scrapes per-node CPU / memory, and
# emits a v1 results envelope JSON to benchmarks/results/.
#
# This is operator-run. CI does not invoke it. Numbers from a laptop
# are NOT publishable — see BENCHMARKS.md.
#
# Required environment:
#   docker, docker compose v2, jq, curl
#
# Optional environment:
#   STORE_IMAGE, LOADGEN_IMAGE  override container images
#   RESULTS_DIR                 default: ./benchmarks/results
#   DURATION_SECONDS            default: 300
#   WARMUP_SECONDS              default: 30
#   PAYLOAD_SIZE                default: 1024
#   PRODUCERS                   default: 10
#   TARGET_WPS                  default: 15000

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BENCH_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
COMPOSE_FILE="${BENCH_DIR}/docker/docker-compose.store.yml"
CONFIG_FILE="${BENCH_DIR}/configs/store-write-throughput.yaml"

RESULTS_DIR="${RESULTS_DIR:-${BENCH_DIR}/results}"
DURATION_SECONDS="${DURATION_SECONDS:-300}"
WARMUP_SECONDS="${WARMUP_SECONDS:-30}"
PAYLOAD_SIZE="${PAYLOAD_SIZE:-1024}"
PRODUCERS="${PRODUCERS:-10}"
TARGET_WPS="${TARGET_WPS:-15000}"

mkdir -p "${RESULTS_DIR}"

for cmd in docker jq curl; do
    if ! command -v "${cmd}" >/dev/null 2>&1; then
        echo "missing required command: ${cmd}" >&2
        exit 2
    fi
done

if ! docker compose version >/dev/null 2>&1; then
    echo "docker compose v2 plugin is required" >&2
    exit 2
fi

cleanup() {
    echo "[store-write-throughput] tearing down compose stack..."
    docker compose -f "${COMPOSE_FILE}" down -v --remove-orphans >/dev/null 2>&1 || true
}
trap cleanup EXIT

export STORE_IMAGE="${STORE_IMAGE:-ghcr.io/aryamind-tech/onde-store-server:0.1.0-SNAPSHOT}"
export LOADGEN_IMAGE="${LOADGEN_IMAGE:-ghcr.io/aryamind-tech/onde-loadgen:0.1.0-SNAPSHOT}"
export LOADGEN_DURATION_SECONDS="${DURATION_SECONDS}"
export LOADGEN_WARMUP_SECONDS="${WARMUP_SECONDS}"
export LOADGEN_PAYLOAD_SIZE="${PAYLOAD_SIZE}"
export LOADGEN_PRODUCERS="${PRODUCERS}"
export LOADGEN_TARGET_WPS="${TARGET_WPS}"
export RESULTS_DIR

echo "[store-write-throughput] config: ${CONFIG_FILE}"
echo "[store-write-throughput] results dir: ${RESULTS_DIR}"
echo "[store-write-throughput] duration: ${DURATION_SECONDS}s warmup: ${WARMUP_SECONDS}s"

echo "[store-write-throughput] bringing up stack..."
docker compose -f "${COMPOSE_FILE}" up -d store-1 store-2 store-3

echo "[store-write-throughput] waiting for cluster health..."
deadline=$(( SECONDS + 180 ))
for n in store-1 store-2 store-3; do
    while true; do
        state=$(docker inspect -f '{{.State.Health.Status}}' "${n}" 2>/dev/null || echo "unknown")
        if [[ "${state}" == "healthy" ]]; then
            echo "  ${n}: healthy"
            break
        fi
        if (( SECONDS > deadline )); then
            echo "timeout waiting for ${n} to become healthy" >&2
            exit 1
        fi
        sleep 2
    done
done

echo "[store-write-throughput] starting load generator..."
docker compose -f "${COMPOSE_FILE}" up --no-deps loadgen

# Background sampler for per-node CPU / memory while loadgen ran.
SAMPLE_FILE="${RESULTS_DIR}/store-stats.tsv"
docker stats --no-stream --format \
    '{{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}' \
    store-1 store-2 store-3 >"${SAMPLE_FILE}" || true

LOADGEN_JSON="${RESULTS_DIR}/loadgen.json"
if [[ ! -s "${LOADGEN_JSON}" ]]; then
    echo "loadgen did not produce ${LOADGEN_JSON}" >&2
    exit 1
fi

git_commit=$(git -C "${BENCH_DIR}/.." rev-parse HEAD 2>/dev/null || echo "unknown")
timestamp=$(date -u +"%Y-%m-%dT%H:%M:%SZ")
out_file="${RESULTS_DIR}/${timestamp//[:]/-}-store-write-throughput.json"

jq -n \
    --arg ts "${timestamp}" \
    --arg commit "${git_commit}" \
    --arg name "store-write-throughput" \
    --arg cpu "$(uname -p 2>/dev/null || echo unknown)" \
    --arg os "$(uname -sr)" \
    --argjson cpu_count "$(nproc 2>/dev/null || echo 0)" \
    --argjson mem_gb "$(awk '/MemTotal/ { printf "%d", $2 / 1024 / 1024 }' /proc/meminfo 2>/dev/null || echo 0)" \
    --argjson nodes 3 \
    --argjson duration "${DURATION_SECONDS}" \
    --argjson payload "${PAYLOAD_SIZE}" \
    --argjson producers "${PRODUCERS}" \
    --slurpfile loadgen "${LOADGEN_JSON}" \
    '{
        "$schema": "https://onde.io/benchmarks/schema/v1",
        version: "1",
        timestamp: $ts,
        git_commit: $commit,
        benchmark: $name,
        category: "component",
        environment: {
            cpu_model: $cpu,
            cpu_count: $cpu_count,
            memory_gb: $mem_gb,
            os: $os,
            jvm: "n/a (server-side runs in container)",
            node_count: $nodes,
            instance_type: "local-docker"
        },
        config: {
            duration_seconds: $duration,
            payload_size_bytes: $payload,
            concurrency: $producers
        },
        results: ($loadgen[0].results // {}),
        raw_artifacts: [
            ("results/" + ($ts | sub(":";"-";"g")) + "-loadgen.json"),
            "results/store-stats.tsv"
        ]
    }' >"${out_file}"

cp "${LOADGEN_JSON}" "${RESULTS_DIR}/${timestamp//[:]/-}-loadgen.json"

echo "[store-write-throughput] wrote ${out_file}"
