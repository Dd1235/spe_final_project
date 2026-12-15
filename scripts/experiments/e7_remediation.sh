#!/usr/bin/env bash
# E7: the full incident loop on real damage. A seeded fault goes out as a canary under load, the
# gate rolls it back, then remediate plans (dry run) and applies the repair, and the reconciler's
# violations for that release are watched until they read zero.
#   IMAGE_TAG=<good> scripts/experiments/e7_remediation.sh [RATE=60] [faults...]
# Needs the fault images from e6_fault_matrix_canary.sh (tally:<good>-<fault>).
source "$(dirname "$0")/lib.sh"
RATE=${1:-60}; shift || true
FAULTS=("${@:-fee_float32 idem_per_instance}"); FAULTS=(${FAULTS[*]})
OUT=$RESULTS/e7_remediation.csv
HDR="date,good_tag,fault,bad_tag,verdict,detect_s,payments_by_version,fee_adjustments,duplicate_reversals,merchant_delta_minor,customer_refunds_minor,plan_s,apply_s,applied,violations_before,violations_after,clean_after_s,replan_findings"

# viol <tag> -> the latest reconciler reading for I1-I4, summed, for one release (from Elasticsearch)
viol() {
  python3 - "$1" <<'PY'
import json, sys, urllib.request
body = {"size": 40, "sort": [{"@timestamp": "desc"}],
        "query": {"bool": {"filter": [{"term": {"msg": "invariant_check"}}, {"term": {"app_version": sys.argv[1]}}]}}}
req = urllib.request.Request("http://localhost:9200/tally-logs-*/_search", data=json.dumps(body).encode(),
                             headers={"Content-Type": "application/json"})
hits = json.load(urllib.request.urlopen(req, timeout=15))["hits"]["hits"]
latest = {}
for h in hits:
    latest.setdefault(h["_source"]["invariant"], h["_source"].get("violations", 0))
print(sum(latest.values()) if latest else -1)
PY
}

# remediate <bad-tag> <plan|apply> -> the job's report line (JSON)
remediate() {
  local extra=()
  [[ $2 == apply ]] && extra=(-e remediate_apply=true -e "remediate_reason=E7 experiment, run $(date +%s)")
  local job="e7-$2-$(date +%H%M%S)"
  (cd "$ROOT/ansible" && ansible-playbook remediate.yml -e bad_version="$1" -e remediate_job_name="$job" ${extra[@]+"${extra[@]}"} >/dev/null)
  k logs "job/$job" -c remediate | grep -E '"msg":"remediation_(plan|applied)"' | tail -1
}

deploy_stable
start_loadgen e7 "$RATE" "$(( ${#FAULTS[@]} * 420 + 120 ))s" "e7-remediation"
sleep 30
for f in "${FAULTS[@]}"; do
  tag="$IMAGE_TAG-$f-r1-$(date +%H%M%S)"
  node_tag "$IMAGE_TAG-$f" "$tag"
  gate=$(canary_run "$tag")
  sleep 15   # one more reconciler cycle, so the reading below includes the canary's last payments
  before=$(viol "$tag")
  t0=$(python3 -c "import time; print(time.time())"); plan=$(remediate "$tag" plan); t1=$(python3 -c "import time; print(time.time())")
  applied=$(remediate "$tag" apply); t2=$(python3 -c "import time; print(time.time())")
  # Wait for the reconciler to see the repaired ledger.
  after=$before; waited=0
  while (( waited < 120 )); do
    sleep 5; waited=$((waited + 5))
    after=$(viol "$tag"); [[ $after == 0 ]] && break
  done
  replan=$(remediate "$tag" plan)
  row=$(python3 - "$gate" "$plan" "$applied" "$replan" "$t0" "$t1" "$t2" <<'PY'
import json, sys
gate = sys.argv[1].split(",")
p, a, rp = (json.loads(x) for x in sys.argv[2:5])
t0, t1, t2 = map(float, sys.argv[5:8])
print(",".join(str(x) for x in [gate[0], gate[1], p["payments_by_version"], p["fee_adjustments"], p["duplicate_reversals"],
      p["merchant_delta_minor"], p["customer_refunds_minor"], round(t1 - t0, 1), round(t2 - t1, 1), a["applied"]]))
print(rp["fee_adjustments"] + rp["duplicate_reversals"] + rp.get("hold_releases", 0))
PY
)
  main=$(head -1 <<<"$row"); replan_n=$(tail -1 <<<"$row")
  csv_row "$OUT" "$HDR" "$(date -u +%FT%TZ),$IMAGE_TAG,$f,$tag,$main,$before,$after,$waited,$replan_n"
  log "E7 $f: $main violations $before -> $after in ${waited}s; re-plan finds $replan_n"
  sleep 20
done
k delete job e7 --wait=false >/dev/null 2>&1 || true
