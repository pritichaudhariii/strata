#!/usr/bin/env bash
# The correctness gate from the command line: every format must end with exactly the table that
# plain Parquet holds, after the same inserts, updates and deletes. Usage: scripts/check.sh [format...]
set -uo pipefail
cd "$(dirname "$0")/.."
ROOT="${STRATA_CHECK_ROOT:-file:///tmp/strata-check}"
FORMATS=("$@")
[ ${#FORMATS[@]} -eq 0 ] && FORMATS=(hudi-cow-bloom hudi-cow-rli hudi-cow-simple hudi-cow-bucket hudi-mor-bloom hudi-mor-rli hudi-mor-bucket iceberg-cow iceberg-mor delta delta-dv)
rm -rf "${ROOT#file://}"
COMMON=(--rows 4000 --batches 3 --update-pct 10 --insert-pct 5 --delete-pct 3 --seed 7 --target-file-mb 1 --root "$ROOT")
fail=0
for keys in uuid ordered; do
  ref=$(scripts/run.sh run --format reference --keys $keys "${COMMON[@]}" --results /tmp/strata-check.jsonl --label check-$keys 2>/dev/null | grep '^rows=')
  echo "reference/$keys: $ref"
  for f in "${FORMATS[@]}"; do
    got=$(scripts/run.sh run --format "$f" --keys $keys "${COMMON[@]}" --results /tmp/strata-check.jsonl --label check-$keys 2>/tmp/strata-check-$f-$keys.err | grep '^rows=')
    if [ "$got" == "$ref" ]; then echo "PASS $f/$keys  $got"; else echo "FAIL $f/$keys  got [$got] want [$ref]  (see /tmp/strata-check-$f-$keys.err)"; fail=1; fi
  done
done
exit $fail
