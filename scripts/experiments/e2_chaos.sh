#!/usr/bin/env bash
# E2: kill a random Tally pod (SIGKILL, no grace) every 30 s under load.
#   scripts/experiments/e2_chaos.sh [MINUTES=10] [RATE=100] [condition=outbox|direct]
# "direct" is the ablation: payments-api publishes to Kafka after commit instead of via the outbox.
source "$(dirname "$0")/lib.sh"
MIN=${1:-10}; RATE=${2:-100}; COND=${3:-outbox}
abl=false; [[ $COND == direct ]] && abl=true

log "E2 $COND: deploying $IMAGE_TAG (ablate_outbox=$abl)"
deploy_stable -e ablate_outbox=$abl
start_ts=$(psql_q "select now()")
start_loadgen e2 "$RATE" "$(( MIN * 60 + 20 ))s" "e2-$COND"
end=$(( $(date +%s) + MIN * 60 ))
kills=0
while (( $(date +%s) < end )); do
  sleep 30
  pod=$(k get pods -l 'app in (payments-api,outbox-relay,balance-projector,reconciler,kafka)' \
          --field-selector=status.phase=Running -o name | python3 -c 'import random,sys; print(random.choice(sys.stdin.read().split()))')
  k delete "$pod" --grace-period=0 --force >/dev/null 2>&1 || true
  kills=$((kills + 1)); log "killed $pod"
done
s=$(wait_loadgen e2)
log "waiting 150s for the pipeline to settle"
sleep 150
unprojected=$(psql_q "select count(*) from payments p where p.created_at >= '$start_ts' and not exists (select 1 from processed_events pe where pe.payment_id = p.id)")
lag=$(psql_q "select coalesce(round(extract(epoch from max(published_at - created_at))*1000), 0) from outbox where created_at >= '$start_ts'")
csv_row "$RESULTS/e2_chaos.csv" "date,git_sha,condition,minutes,rate,pods_killed,events_lost,outbox_lag_max_ms,$SUMMARY_HEADER" \
  "$(date -u +%FT%TZ),$IMAGE_TAG,$COND,$MIN,$RATE,$kills,$unprojected,$lag,$(summary_fields "$s")"
log "E2 $COND: kills=$kills events_lost=$unprojected outbox_lag_max=${lag}ms $(summary_fields "$s")"
[[ $abl == true ]] && deploy_stable
