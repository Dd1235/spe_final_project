#!/usr/bin/env bash
# E2: a seeded nemesis. Every 30 s under load, SIGKILL (no grace) one pod chosen from the API,
# relay, projector, reconciler, Kafka and PostgreSQL. The same SEED gives the same schedule.
#   scripts/experiments/e2_chaos.sh [MINUTES=10] [RATE=100] [condition=outbox|direct] [SEED=1]
# "direct" is the ablation: payments-api publishes to Kafka after commit instead of via the outbox.
# A killed API pod or database cuts requests mid-flight: the client cannot know whether the charge
# committed and retries with the same key. The loadgen counts those unknown outcomes, how many had
# in fact committed, and audits every key for loss or duplication.
source "$(dirname "$0")/lib.sh"
MIN=${1:-10}; RATE=${2:-100}; COND=${3:-outbox}; SEED=${4:-1}
ROLES=(payments-api outbox-relay balance-projector reconciler kafka postgres)
# The schedule: which role is hit at each step, fixed by the seed.
SCHEDULE=($(python3 -c "import random; r = random.Random($SEED); print(' '.join(r.choice('${ROLES[*]}'.split()) for _ in range($MIN * 2)))"))
abl=false; [[ $COND == direct ]] && abl=true

log "E2 $COND: deploying $IMAGE_TAG (ablate_outbox=$abl)"
deploy_stable -e ablate_outbox=$abl
start_ts=$(psql_q "select now()")
start_loadgen e2 "$RATE" "$(( MIN * 60 + 20 ))s" "e2-$COND"
end=$(( $(date +%s) + MIN * 60 ))
kills=0; hit=""
while (( $(date +%s) < end )) && (( kills < ${#SCHEDULE[@]} )); do
  sleep 30
  role=${SCHEDULE[$kills]}
  pod=$(k get pods -l "app=$role" --field-selector=status.phase=Running -o name | sort | head -1)
  [[ -n $pod ]] && k delete "$pod" --grace-period=0 --force >/dev/null 2>&1 || true
  kills=$((kills + 1)); hit="$hit $role"; log "step $kills: killed ${pod:-<none running> ($role)}"
done
s=$(wait_loadgen e2)
log "waiting 150s for the pipeline to settle"
sleep 150
unprojected=$(psql_q "select count(*) from payments p where p.created_at >= '$start_ts' and not exists (select 1 from processed_events pe where pe.payment_id = p.id)")
lag=$(psql_q "select coalesce(round(extract(epoch from max(published_at - created_at))*1000), 0) from outbox where created_at >= '$start_ts'")
unknown=$(python3 -c 'import json,sys; s=json.loads(sys.argv[1]); print("%s,%s" % (s.get("unknown_outcome", ""), s.get("unknown_committed", "")))' "$s")
csv_row "$RESULTS/e2_chaos.csv" "date,git_sha,condition,seed,minutes,rate,pods_killed,victims,events_lost,outbox_lag_max_ms,unknown_outcome,unknown_committed,$SUMMARY_HEADER" \
  "$(date -u +%FT%TZ),$IMAGE_TAG,$COND,$SEED,$MIN,$RATE,$kills,\"${hit# }\",$unprojected,$lag,$unknown,$(summary_fields "$s")"
log "E2 $COND: kills=$kills events_lost=$unprojected outbox_lag_max=${lag}ms $(summary_fields "$s")"
if [[ $abl == true ]]; then deploy_stable; fi
