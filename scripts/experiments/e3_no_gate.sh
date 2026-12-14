#!/usr/bin/env bash
# E3 ablation: a health-check-only pipeline would promote the bug to 100% of traffic.
# Runs the bug as the stable release for MINUTES, then restores the good release, and counts
# the payments that break an invariant.
#   IMAGE_TAG=<good> scripts/experiments/e3_no_gate.sh <bug-image-tag> <bug-name> [MINUTES=2] [RATE=60]
source "$(dirname "$0")/lib.sh"
BUG=$1; NAME=$2; MIN=${3:-2}; RATE=${4:-60}
start_loadgen e3n "$RATE" "$(( MIN * 60 + 90 ))s" "e3-nogate-$NAME"
since=$(psql_q "select now()")
(cd "$ROOT/ansible" && ansible-playbook deploy.yml -e image_repo="$IMAGE_REPO" -e image_tag="$BUG" -e track=stable >/dev/null)
k rollout status deploy/payments-api --timeout=180s >/dev/null
log "bug $BUG serving 100% of traffic for ${MIN}m"
sleep $(( MIN * 60 ))
deploy_stable
s=$(wait_loadgen e3n)
payments=$(psql_q "select count(*) from payments where app_version = '$BUG' and created_at >= '$since'")
if [[ $NAME == fee* ]]; then
  bad=$(psql_q "select count(*) from payments where app_version = '$BUG' and created_at >= '$since' and status = 'succeeded' and fee_minor <> (amount_minor*290+5000)/10000+30")
else
  bad=$(python3 -c 'import json,sys; print(json.loads(sys.argv[1])["duplicated"])' "$s")
fi
csv_row "$RESULTS/e3_no_gate.csv" "date,git_sha,bug,minutes,rate,bug_payments,bad_payments" \
  "$(date -u +%FT%TZ),$BUG,$NAME,$MIN,$RATE,$payments,$bad"
log "E3 no gate $NAME: $bad bad of $payments payments in ${MIN}m"
