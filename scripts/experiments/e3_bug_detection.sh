#!/usr/bin/env bash
# E3: put a demo bug in the canary, let the invariant gate decide, roll back. Repeat.
#   IMAGE_TAG=<good> scripts/experiments/e3_bug_detection.sh <bug-image-tag> <bug-name> [RUNS=5] [RATE=60]
# Records seconds from canary ready to the gate's verdict, rollback time and payments affected.
# Each run deploys the image under a fresh tag, so its app_version (and its evidence) is its own.
source "$(dirname "$0")/lib.sh"
BUG=$1; NAME=$2; RUNS=${3:-5}; RATE=${4:-60}

deploy_stable
start_loadgen e3 "$RATE" "$(( RUNS * 150 + 120 ))s" "e3-$NAME"
sleep 20
for i in $(seq 1 "$RUNS"); do
  tag="$BUG-r$i-$(date +%H%M%S)"
  node_tag "$BUG" "$tag"
  row=$(canary_run "$tag")
  csv_row "$RESULTS/e3_bug_detection.csv" "date,git_sha,bug,run,verdict,detect_s,rollback_s,canary_requests,canary_payments,violations,reasons" \
    "$(date -u +%FT%TZ),$BUG,$NAME,$i,$row"
  log "E3 $NAME run $i: $row"
  sleep 30
done
k delete job e3 --wait=false >/dev/null 2>&1 || true
