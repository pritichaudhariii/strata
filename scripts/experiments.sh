#!/usr/bin/env bash
# The three experiments behind docs/RESULTS.md. Every run replays the same seeded workload into one
# format. Runs are independent, so CI runs them in parallel (one job per run).
#
#   scripts/experiments.sh list           the runs, one per line: index|experiment|format|keys
#   scripts/experiments.sh matrix [N,N]   the same as a JSON matrix for GitHub Actions (optionally only runs N,N)
#   scripts/experiments.sh run N          run number N (needs `mvn -DskipTests package` first)
#   scripts/experiments.sh all            every run, one after another
#
#   e1  formats:     Hudi (CoW, MoR), Iceberg (CoW, MoR), Delta (with and without deletion vectors)
#   e2  index:       Hudi MoR with the Bloom, Simple and record-level index, random vs ordered keys,
#                    while the table grows
#   e3  compaction:  Hudi MoR, compaction every N batches, off the write path
#   e4  recent:      the e2 workload, but updates and deletes only touch the newest tenth of the table,
#                    which is what lets the Bloom index prune files by key range
#
# Tables live on local disk by default (STRATA_ROOT overrides; s3a://strata with scripts/minio.sh runs
# them on MinIO). STRATA_ROWS sets the size of the initial table (default 2,000,000).
set -uo pipefail
cd "$(dirname "$0")/.."
ROWS="${STRATA_ROWS:-2000000}"
ROOT="${STRATA_ROOT:-file://${STRATA_DATA:-$HOME/.strata-data}/tables}"
export STRATA_PARALLELISM="${STRATA_PARALLELISM:-8}"

E1=(--rows "$ROWS" --batches 5 --update-pct 5 --insert-pct 2 --delete-pct 0.5 --target-file-mb 16 --probe-every 5)
# the growth workload: the table grows 15% a batch, so it ends about three times the size it started
E2=(--rows "$ROWS" --batches 8 --update-pct 5 --insert-pct 15 --delete-pct 0.5 --target-file-mb 4 --probe-every 8)
E3=(--rows "$ROWS" --batches 8 --update-pct 10 --insert-pct 2 --delete-pct 0.5 --target-file-mb 16 --probe-every 1)
E4=(--rows "$ROWS" --batches 8 --update-pct 5 --insert-pct 15 --delete-pct 0.5 --hot 0.1 --target-file-mb 4 --probe-every 8)

RUNS=()
for f in hudi-cow-rli hudi-mor-rli iceberg-cow iceberg-mor delta delta-dv; do RUNS+=("e1|$f|uuid"); done
for idx in bloom simple rli; do RUNS+=("e2|hudi-mor-$idx|uuid"); done
for idx in bloom rli; do RUNS+=("e2|hudi-mor-$idx|ordered"); done
for n in 0 1 3; do RUNS+=("e3|hudi-mor-rli|uuid|$n"); done
for keys in uuid ordered; do for idx in bloom rli; do RUNS+=("e4|hudi-mor-$idx|$keys"); done; done

args_for() {  # args_for <experiment>
  case "$1" in e1) echo "${E1[@]}" ;; e2) echo "${E2[@]}" ;; e3) echo "${E3[@]}" ;; e4) echo "${E4[@]}" ;; esac
}

label_of() {  # label_of <experiment> [compact-every]
  case "$1" in e1) echo e1-formats ;; e2) echo e2-index ;; e3) echo e3-compaction ;; e4) echo e4-recent-updates ;; esac
}

run_one() {  # run_one <index>
  IFS='|' read -r exp fmt keys extra <<<"${RUNS[$1]}"
  local label out
  label=$(label_of "$exp" "${extra:-0}")
  mkdir -p results logs
  local name="$exp-$fmt-$keys${extra:+-c$extra}"
  local out="results/$name.jsonl"
  rm -f "$out"
  local more=()
  [ "$exp" = e3 ] && more=(--compact-every "$extra")
  echo "[$(date +%H:%M:%S)] $label $fmt keys=$keys"
  # the Spark log is kept next to the result: a run that stops early must be explainable
  # shellcheck disable=SC2046
  scripts/run.sh run --format "$fmt" --keys "$keys" --label "$label" --results "$out" --root "$ROOT" \
      $(args_for "$exp") ${more[@]+"${more[@]}"} 2>"logs/$name.log"
  local rc=$?
  [ $rc -ne 0 ] && { echo "RUN FAILED ($rc): $label $fmt keys=$keys"; tail -40 "logs/$name.log"; }
  case "$ROOT" in file://*) rm -rf "${ROOT#file://}/tables" ;; esac
  return $rc
}

case "${1:-all}" in
  list) for i in "${!RUNS[@]}"; do echo "$i|${RUNS[$i]}"; done ;;
  matrix)
    only=",${2:-},"
    first=1
    printf '{"include":['
    for i in "${!RUNS[@]}"; do
      case "${2:-all}" in all) ;; *) case "$only" in *",$i,"*) ;; *) continue ;; esac ;; esac
      IFS='|' read -r exp fmt keys extra <<<"${RUNS[$i]}"
      [ $first -eq 0 ] && printf ','
      first=0
      printf '{"n":%d,"name":"%s-%s-%s%s"}' "$i" "$exp" "$fmt" "$keys" "${extra:+-c$extra}"
    done
    printf ']}\n' ;;
  run) run_one "$2" ;;
  all) for i in "${!RUNS[@]}"; do run_one "$i"; done ;;
  *) echo "usage: $0 list|matrix|run N|all" >&2; exit 2 ;;
esac
