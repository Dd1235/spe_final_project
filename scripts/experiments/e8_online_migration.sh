#!/usr/bin/env bash
# E8: deploy a release whose migrations change live tables (0003: new columns and a NOT VALID
# check; 0004: VALIDATE CONSTRAINT and CREATE INDEX CONCURRENTLY) while the load generator runs,
# and record how long the migration took and whether any request failed.
#   IMAGE_TAG=<new> FROM_TAG=<old> scripts/experiments/e8_online_migration.sh [RATE=100]
source "$(dirname "$0")/lib.sh"
RATE=${1:-100}; FROM=${FROM_TAG:?FROM_TAG is the release currently deployed}
OUT=$RESULTS/e8_online_migration.csv
pending=$(psql_q "select count(*) from schema_migrations where version in ('0003_corrections', '0004_online_indexes')")
if [[ $pending != 0 ]]; then log "E8: migrations already applied; nothing to measure"; exit 0; fi
rows=$(psql_q "select count(*) from payments")
entries=$(psql_q "select count(*) from journal_entries")

start_loadgen e8 "$RATE" "150s" "e8-online-migration"
sleep 30
t0=$(python3 -c 'import time; print(time.time())')
(cd "$ROOT/ansible" && ansible-playbook deploy.yml -e image_repo="$IMAGE_REPO" -e image_tag="$IMAGE_TAG" -e track=stable >/dev/null)
t1=$(python3 -c 'import time; print(time.time())')
k rollout status deploy/payments-api --timeout=180s >/dev/null
job=$(k get jobs -l app=migrate,version="$IMAGE_TAG" -o name | head -1)
mig_s=$(k get "$job" -o json | python3 -c '
import json, sys, datetime as d
s = json.load(sys.stdin)["status"]
f = lambda x: d.datetime.fromisoformat(x.replace("Z", "+00:00"))
print(round((f(s["completionTime"]) - f(s["startTime"])).total_seconds(), 1))')
line=$(k logs "$job" -c migrate 2>/dev/null | grep 'migrations complete' | tail -1)
applied=$(python3 -c 'import json,sys; print(";".join(json.loads(sys.argv[1])["migrations"] or []))' "$line")
sql_ms=$(python3 -c 'import json,sys; print(json.loads(sys.argv[1])["duration_ms"])' "$line")
s=$(wait_loadgen e8)
csv_row "$OUT" "date,from_tag,to_tag,payments_rows,journal_entries_rows,rate,migration_sql_ms,migration_job_s,deploy_s,applied,$SUMMARY_HEADER" \
  "$(date -u +%FT%TZ),$FROM,$IMAGE_TAG,$rows,$entries,$RATE,$sql_ms,$mig_s,$(python3 -c "print(round($t1 - $t0, 1))"),$applied,$(summary_fields "$s")"
log "E8: $rows payments; migrations ${sql_ms} ms (job ${mig_s}s); $(summary_fields "$s")"
