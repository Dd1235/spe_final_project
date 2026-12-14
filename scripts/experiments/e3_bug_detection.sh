#!/usr/bin/env bash
# E3: put a demo bug in the canary, let the invariant gate decide, roll back. Repeat.
#   IMAGE_TAG=<good> scripts/experiments/e3_bug_detection.sh <bug-image-tag> <bug-name> [RUNS=5] [RATE=60]
# Records seconds from canary ready to the gate's verdict, rollback time and payments affected.
source "$(dirname "$0")/lib.sh"
BUG=$1; NAME=$2; RUNS=${3:-5}; RATE=${4:-60}

deploy_stable
start_loadgen e3 "$RATE" "$(( RUNS * 120 + 120 ))s" "e3-$NAME"
sleep 20
for i in $(seq 1 "$RUNS"); do
  since=$(python3 -c 'import time; print(int(time.time()*1000))')
  (cd "$ROOT/ansible" && ansible-playbook deploy.yml -e image_repo="$IMAGE_REPO" -e image_tag="$BUG" -e track=canary >/dev/null)
  t_ready=$(python3 -c 'import time; print(time.time())')
  verdict=$("$ROOT/scripts/canary_gate.py" --version "$BUG" --since-ms "$since" --window 180 --poll 5 | tail -1) || true
  t_verdict=$(python3 -c 'import time; print(time.time())')
  (cd "$ROOT/ansible" && ansible-playbook deploy.yml -e track=abort >/dev/null)
  t_rolled=$(python3 -c 'import time; print(time.time())')
  # Payments the canary wrote that break an invariant, counted in the database afterwards.
  bad=$(psql_q "select count(*) from payments where app_version = '$BUG' and created_at > to_timestamp($since/1000.0)")
  row=$(python3 - "$verdict" "$t_ready" "$t_verdict" "$t_rolled" "$bad" <<'PY'
import json, sys
v = json.loads(sys.argv[1]); r, d, b = map(float, sys.argv[2:5])
viol = sum(x["violations"] for x in v["invariants"].values())
print(f'{v["verdict"]},{d - r:.1f},{b - d:.1f},{v["canary"].get("requests", 0)},{sys.argv[5]},{viol},"{"; ".join(v["reasons"])}"')
PY
)
  csv_row "$RESULTS/e3_bug_detection.csv" "date,git_sha,bug,run,verdict,detect_s,rollback_s,canary_requests,canary_payments,violations,reasons" \
    "$(date -u +%FT%TZ),$BUG,$NAME,$i,$row"
  log "E3 $NAME run $i: $row"
  sleep 30
done
k delete job e3 --wait=false >/dev/null 2>&1 || true
