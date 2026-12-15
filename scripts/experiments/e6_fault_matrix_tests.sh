#!/usr/bin/env bash
# E6, part 1: which pre-deploy layer catches each seeded fault?
#   scripts/experiments/e6_fault_matrix_tests.sh            (ONLY="a b" limits it to those faults)
# For every fault in internal/faults it builds with the fault's tag and runs, in pipeline order:
#   static  - go vet + gosec
#   unit    - unit and property tests (no database)
#   integ   - PostgreSQL integration tests and the outbox -> Kafka -> projector test
# and records the first layer that fails. Faults that pass all three are the ones that reach the
# canary; e6_fault_matrix_canary.sh deploys those.
set -uo pipefail
ROOT=$(cd "$(dirname "$0")/../.." && pwd); cd "$ROOT"
OUT=$ROOT/results/e6_fault_matrix_tests.csv
PORT=55439
docker rm -f tally-e6-pg >/dev/null 2>&1
docker run -d --name tally-e6-pg -e POSTGRES_PASSWORD=e6 -p 127.0.0.1:$PORT:5432 postgres:16-alpine >/dev/null
trap 'docker rm -f tally-e6-pg >/dev/null 2>&1' EXIT
until docker exec tally-e6-pg pg_isready -U postgres >/dev/null 2>&1; do sleep 1; done; sleep 2
DB="postgres://postgres:e6@127.0.0.1:$PORT/postgres?sslmode=disable"

[[ -f $OUT ]] || echo "date,git_sha,fault,caught_by,failing_tests" > "$OUT"
SHA=$(git rev-parse --short HEAD)
failing() { grep -E '^\s*--- FAIL' | sed -E 's/.*--- FAIL: ([^ ]+).*/\1/' | sort -u | head -6 | paste -sd';' -; }

for f in internal/faults/fault_*.go; do
  tag=$(basename "$f" .go); fault=${tag#fault_}
  [[ -n ${ONLY:-} && " $ONLY " != *" $fault "* ]] && continue
  layer=none; tests=""
  if ! go vet -tags "$tag" ./... >/dev/null 2>&1 || ! gosec -quiet -tags "$tag" ./... >/dev/null 2>&1; then
    layer=static
  else
    out=$(env -u TALLY_TEST_DATABASE_URL go test -count=1 -tags "$tag" ./... 2>&1)
    if [[ $? -ne 0 ]]; then layer=unit; tests=$(failing <<<"$out")
    else
      out=$(TALLY_TEST_DATABASE_URL=$DB go test -count=1 -p 1 -tags "$tag" ./... 2>&1)
      if [[ $? -ne 0 ]]; then layer=integration; tests=$(failing <<<"$out"); fi
    fi
  fi
  echo "$(date -u +%FT%TZ),$SHA,$fault,$layer,$tests" >> "$OUT"
  echo "[$(date +%T)] $fault -> $layer ${tests:+($tests)}"
done
