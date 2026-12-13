#!/usr/bin/env bash
#
#  SPDX-License-Identifier: Apache-2.0
#
#  Copyright The original authors
#
#  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
#

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
MVNW="$REPO_ROOT/mvnw"
POM="$SCRIPT_DIR/pom.xml"
UBER_JAR="$SCRIPT_DIR/target/benchmarks.jar"

DATA_DIR="${DATA_DIR:-$SCRIPT_DIR/data}"
RESULTS_DIR="${RESULTS_DIR:-$SCRIPT_DIR/results}"
MAX_LOAD1="${MAX_LOAD1:-0.75}"
MIN_CPU_IDLE="${MIN_CPU_IDLE:-90.0}"
IDLE_TIMEOUT_SEC="${IDLE_TIMEOUT_SEC:-300}"

COMMON_JVM_ARGS=(
  --enable-native-access=ALL-UNNAMED
  --add-modules jdk.incubator.vector
)

usage() {
  cat <<'EOF'
Usage: ./run-benchmarks.sh <command> [options]

Commands:
  build                    Build target/benchmarks.jar (standalone Maven build)
  idle-check               Run IdleGate once and print machine health
  generate-small-medium    Generate 'small' and 'medium' tiers
  generate-large           Generate 'large-in-ram' (>2 GiB) and 'large-beyond-ram' (>31 GiB) tiers
  generate-all             Generate all four dataset tiers
  clean-large              Delete large-in-ram and large-beyond-ram datasets (~41 GiB reclaimed)
  clean-all                Delete all generated datasets under DATA_DIR
  startup                  Run IdleGate + StartupBenchmarkRunner
  jmh [filter]             Run IdleGate + JMH ReadBenchmarks/WriteBenchmarks with -prof gc
  large                    Run IdleGate (--min-mem-gib 20) + LargeScaleBenchmarkRunner
  all                      Generate all datasets, then run startup, jmh, and large suites

Environment overrides:
  DATA_DIR                 Dataset root (default: system-benchmarks/data)
  RESULTS_DIR              Results output dir (default: system-benchmarks/results)
  MAX_LOAD1                IdleGate max 1-min load average (default: 0.75)
  MIN_CPU_IDLE             IdleGate min CPU idle % (default: 90.0)
  IDLE_TIMEOUT_SEC         IdleGate wait timeout in seconds (default: 300)
  FORCE=true               Pass --force to DatasetGenerator
EOF
}

ensure_jar() {
  if [[ ! -f "$UBER_JAR" ]]; then
    build_jar
  fi
}

build_jar() {
  echo "== Building standalone benchmark subproject ($POM)"
  "$MVNW" -f "$POM" clean package -DskipTests
}

run_idle_gate() {
  local label="$1"
  local min_mem_gib="${2:-0}"
  local snapshot_file="${3:-}"
  ensure_jar
  mkdir -p "$RESULTS_DIR"
  local args=(
    -Xms256m -Xmx512m
    "${COMMON_JVM_ARGS[@]}"
    -cp "$UBER_JAR"
    dev.hardwood.investigation.util.IdleGate
    --max-load1 "$MAX_LOAD1"
    --min-cpu-idle "$MIN_CPU_IDLE"
    --timeout-sec "$IDLE_TIMEOUT_SEC"
    --label "$label"
  )
  if [[ "$min_mem_gib" -gt 0 ]]; then
    args+=(--min-mem-gib "$min_mem_gib")
  fi
  if [[ -n "$snapshot_file" ]]; then
    args+=(--snapshot-out "$snapshot_file")
  fi
  java "${args[@]}"
}

run_generator() {
  ensure_jar
  local gen_args=(
    -Xms512m -Xmx2g
    "${COMMON_JVM_ARGS[@]}"
    -cp "$UBER_JAR"
    dev.hardwood.investigation.data.DatasetGenerator
    --output-dir "$DATA_DIR"
  )
  if [[ "${FORCE:-false}" == "true" ]]; then
    gen_args+=(--force)
  fi
  gen_args+=("$@")
  java "${gen_args[@]}"
}

if [[ $# -lt 1 ]]; then
  usage
  exit 1
fi

COMMAND="$1"
shift

case "$COMMAND" in
  build)
    build_jar
    ;;
  idle-check)
    run_idle_gate "manual-check" 0 "$RESULTS_DIR/idle-check.json"
    ;;
  generate-small-medium)
    run_generator --tier small
    run_generator --tier medium
    ;;
  generate-large)
    run_generator --tier large-in-ram
    run_generator --tier large-beyond-ram
    ;;
  generate-all)
    run_generator --tier all
    ;;
  clean-large)
    run_generator --clean-large
    ;;
  clean-all)
    run_generator --clean-all
    ;;
  startup)
    run_idle_gate "pre-startup" 0 "$RESULTS_DIR/health-pre-startup.json"
    java -Xms512m -Xmx2g "${COMMON_JVM_ARGS[@]}" -cp "$UBER_JAR" \
      dev.hardwood.investigation.bench.StartupBenchmarkRunner \
      --data-dir "$DATA_DIR" --results-dir "$RESULTS_DIR" "$@"
    run_idle_gate "post-startup" 0 "$RESULTS_DIR/health-post-startup.json"
    ;;
  jmh)
    run_idle_gate "pre-jmh" 0 "$RESULTS_DIR/health-pre-jmh.json"
    mkdir -p "$RESULTS_DIR"
    JMH_FILTER="${1:-dev.hardwood.investigation.bench.(Read|Write)Benchmarks}"
    java -Xms2g -Xmx2g "${COMMON_JVM_ARGS[@]}" -jar "$UBER_JAR" \
      "$JMH_FILTER" \
      -f 3 -wi 3 -w 2s -i 5 -r 2s \
      -prof gc \
      -p "dataDir=$DATA_DIR" \
      -rf json -rff "$RESULTS_DIR/jmh-results.json"
    run_idle_gate "post-jmh" 0 "$RESULTS_DIR/health-post-jmh.json"
    ;;
  large)
    run_idle_gate "pre-large" 20 "$RESULTS_DIR/health-pre-large.json"
    java -Xms2g -Xmx2g "${COMMON_JVM_ARGS[@]}" -cp "$UBER_JAR" \
      dev.hardwood.investigation.bench.LargeScaleBenchmarkRunner \
      --data-dir "$DATA_DIR" --results-dir "$RESULTS_DIR" "$@"
    run_idle_gate "post-large" 0 "$RESULTS_DIR/health-post-large.json"
    ;;
  all)
    build_jar
    run_generator --tier all
    "$0" startup
    "$0" jmh
    "$0" large
    ;;
  --help|-h|help)
    usage
    ;;
  *)
    echo "Unknown command: $COMMAND" >&2
    usage
    exit 1
    ;;
esac
