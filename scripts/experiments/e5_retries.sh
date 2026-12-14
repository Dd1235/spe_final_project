#!/usr/bin/env bash
# E5: client retries with the same key, with idempotency on and off.
#   scripts/experiments/e5_retries.sh [RATE=50] [DURATION=90s]
source "$(dirname "$0")/lib.sh"
RATE=${1:-50}; DUR=${2:-90s}
for abl in false true; do
  cond=$([[ $abl == true ]] && echo "idempotency-off" || echo "idempotency-on")
  deploy_stable -e ablate_idempotency=$abl
  for frac in 0.10 0.30; do
    start_loadgen e5 "$RATE" "$DUR" "e5-$cond-$frac" -e loadgen_retry_frac=$frac
    s=$(wait_loadgen e5)
    csv_row "$RESULTS/e5_retries.csv" "date,git_sha,condition,retry_frac,rate,$SUMMARY_HEADER,replays" \
      "$(date -u +%FT%TZ),$IMAGE_TAG,$cond,$frac,$RATE,$(summary_fields "$s"),$(python3 -c 'import json,sys; print(json.loads(sys.argv[1])["replays"])' "$s")"
    log "E5 $cond retry=$frac: $(summary_fields "$s")"
  done
done
deploy_stable
