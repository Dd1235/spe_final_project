#!/usr/bin/env python3
"""Prints the README results tables (markdown) from results/*.csv."""
import csv
import pathlib
import statistics

R = pathlib.Path(__file__).resolve().parent.parent / "results"


def rows(name):
    p = R / name
    return list(csv.DictReader(p.open())) if p.exists() else []


def last(rs, **match):
    hits = [r for r in rs if all(r.get(k) == v for k, v in match.items())]
    return hits[-1] if hits else None


out = []
pb = rows("pipeline_builds.csv")
if pb:
    # What each build taught; the CSV itself comes from Jenkins (scripts/pipeline_builds.py).
    note = {
        "1": "promoted without analysis: the gate's error was hidden by a pipe, so the gate now fails closed",
        "2": "a good release; one host stall skewed a whole-window p99, so latency is now compared per 10 s bucket",
        "3": "the new admission policy stalled the load generator Job's deletion; fixed with matchConditions and autogen off",
        "4": "Kyverno could not find the SBOM attestation on Docker Hub; attestations now go through OCI referrers",
        "5": "the pipeline's own verify needed the classic signature format flag",
        "6": "release 2 (authorize/capture) promoted; signed image now on every pod (56 min: the laptop slept during the canary)",
        "7": "the large-ticket fee bug: rolled back on I3, then repaired with 16 fee adjustments",
        "8": "the laptop had slept past the database lease; the gate had no evidence and failed closed",
        "9": "same cause; a preflight now stops the pipeline before the canary with the real reason",
        "10": "the revert, promoted with 0 violations",
    }
    out += ["**Pipeline runs: every Jenkins build of the `tally` job**", "",
            "| Build | Trigger | Commit | Outcome | Gate's reason | Minutes | What it showed |", "|---|---|---|---|---|---|---|"]
    for r in pb:
        out.append(f"| #{r['build']} | {r['trigger']} | `{r['commit']}` | {r['outcome']} | {r['reason']} | "
                   f"{int(r['duration_s']) / 60:.0f} | {note.get(r['build'], '')} |")
    out.append("")

e1 = rows("e1_rolling_deploys.csv")
if e1:
    out += ["**E1: rolling deploys under load**", "",
            "| Condition | Deploys | Rate (req/s) | Charges | Lost | Duplicated | Failed charges | 5xx | Connection errors | p99 (ms) |",
            "|---|---|---|---|---|---|---|---|---|---|"]
    for c in ("graceful", "abrupt"):
        r = last(e1, condition=c)
        if r:
            label = "preStop + graceful drain" if c == "graceful" else "ablation: no preStop, no drain"
            out.append(f"| {label} | {r['deploys']} | {r['rate']} | {r['keys']} | {r['lost']} | {r['duplicated']} | {r['failed']} | {r['http_5xx']} | {r['net_errors']} | {r['p99_ms']} |")
    out.append("")

e2 = rows("e2_chaos.csv")
if e2:
    out += ["**E2: seeded nemesis, one pod (API, relay, projector, reconciler, Kafka or PostgreSQL) SIGKILLed every 30 s**", "",
            "| Condition | Seed | Minutes | Pods killed | Charges | Unknown outcomes | ...of which had committed | Lost | Duplicated | Events never projected | Max outbox lag (ms) |",
            "|---|---|---|---|---|---|---|---|---|---|---|"]
    for c in ("outbox", "direct"):
        r = last(e2, condition=c)
        if r:
            label = "transactional outbox" if c == "outbox" else "ablation: publish to Kafka after commit"
            out.append(f"| {label} | {r.get('seed', '')} | {r['minutes']} | {r['pods_killed']} | {r['keys']} | {r.get('unknown_outcome', '')} | {r.get('unknown_committed', '')} | {r['lost']} | {r['duplicated']} | {r['events_lost']} | {r['outbox_lag_max_ms']} |")
    out.append("")

e3 = rows("e3_bug_detection.csv")
if e3:
    out += ["**E3: demo bugs in the canary (invariant gate)**", "",
            "| Bug | Runs | Rolled back | Detection after canary ready (s), median [min-max] | Rollback (s) | Canary payments before rollback (median) | Invariant |",
            "|---|---|---|---|---|---|---|"]
    for bug in ("fee-rounding", "idempotency-bypass"):
        rs = [r for r in e3 if r["bug"] == bug]
        if not rs:
            continue
        d = [float(r["detect_s"]) for r in rs]
        rb = [float(r["rollback_s"]) for r in rs]
        cp = [int(r["canary_payments"]) for r in rs]
        inv = sorted({x.split("=")[0].split(": ")[-1] for r in rs for x in r["reasons"].split(", ") if "=" in x})
        rolled = sum(r["verdict"] == "rollback" for r in rs)
        out.append(f"| {bug} | {len(rs)} | {rolled}/{len(rs)} | {statistics.median(d):.0f} [{min(d):.0f}-{max(d):.0f}] | {statistics.median(rb):.0f} | {statistics.median(cp):.0f} | {', '.join(inv)} |")
    out.append("")

ng = rows("e3_no_gate.csv")
if ng:
    out += ["**E3: the demo bugs without the gate** (health-check-only pipeline, bug promoted to 100% of traffic; "
            "the same bugs through the gate are `fee_float32` and `idem_per_instance` in E6 and E7)", "",
            "| Bug | Minutes at 100% | Rate (req/s) | Payments written by the bug | Bad payments |", "|---|---|---|---|---|"]
    for r in ng:
        out.append(f"| {r['bug']} | {r['minutes']} | {r['rate']} | {r['bug_payments']} | {r['bad_payments']} |")
    out.append("")

e6t = rows("e6_fault_matrix_tests.csv")
e6c = rows("e6_fault_matrix_canary.csv")
if e6t:
    layer_name = {"static": "static checks", "unit": "unit / property tests", "integration": "integration tests", "none": "none"}
    canary = {}
    for r in e6c:
        canary.setdefault(r["fault"], []).append(r)
    # A re-run on a newer base build replaces the earlier runs of that fault (clean releases and the
    # latency fault were re-run after the gate began comparing latency per 10 s bucket).
    base = lambda r: r["base_tag"].split("-")[0]
    canary = {f: [r for r in rs if base(r) == base(rs[-1])] for f, rs in canary.items()}
    out += ["**E6: seeded-bug benchmark, which layer catches each fault**", "",
            "| Fault | Caught before deploy by | Canary verdicts | Detection after canary ready (s), median | Payments the canary wrote before rollback (median) | Gate's reason |",
            "|---|---|---|---|---|---|"]
    latest = {}
    for r in e6t:
        latest[r["fault"]] = r
    order = sorted(latest.values(), key=lambda r: (r["caught_by"] != "none", r["caught_by"], r["fault"]))
    for r in order:
        f = r["fault"]
        cr = canary.get(f, [])
        if r["caught_by"] != "none":
            names = [x for x in r["failing_tests"].split(";") if x]
            tests = ", ".join(f"`{x}`" for x in names[:2]) + (f" +{len(names) - 2} more" if len(names) > 2 else "")
            if cr:  # ablation: deployed as a canary anyway
                rb = [x for x in cr if x["verdict"] == "rollback"]
                det = statistics.median(float(x["detect_s"]) for x in rb) if rb else 0
                why = "; ".join(sorted({x["reasons"].split(";")[0][:60] for x in rb}))
                out.append(f"| `{f}` | {layer_name.get(r['caught_by'], r['caught_by'])} ({tests}); deployed anyway as an ablation | "
                           f"{len(rb)}/{len(cr)} rolled back | {det:.0f} | {statistics.median(int(x['canary_payments']) for x in rb) if rb else 0:.0f} | {why} |")
                continue
            out.append(f"| `{f}` | {layer_name.get(r['caught_by'], r['caught_by'])} ({tests}) | not deployed | | | |")
            continue
        if not cr:
            out.append(f"| `{f}` | none | (not run yet) | | | |")
            continue
        rb = [x for x in cr if x["verdict"] == "rollback"]
        det = statistics.median(float(x["detect_s"]) for x in rb) if rb else None
        pay = statistics.median(int(x["canary_payments"]) for x in rb) if rb else None
        why = "; ".join(sorted({x["reasons"].split(";")[0][:60] for x in rb})) if rb else "promoted (missed)"
        out.append(f"| `{f}` | none | {len(rb)}/{len(cr)} rolled back | {det:.0f} |" if det is not None else f"| `{f}` | none | {len(rb)}/{len(cr)} rolled back | |")
        out[-1] += f" {pay:.0f} | {why} |" if pay is not None else f" | {why} |"
    clean = canary.get("clean", [])
    if clean:
        fp = sum(x["verdict"] == "rollback" for x in clean)
        out += ["", f"Clean releases through the same gate: **{fp} of {len(clean)} rolled back** (false positives)."]
    out.append("")

e7 = rows("e7_remediation.csv")
if e7:
    out += ["**E7: the incident loop: canary, rollback, blast radius, repair**", "",
            "| Fault | Gate verdict | Detected after (s) | Payments by the bad release | Fee adjustments | Duplicates reversed | Customer refunds (Rs) | Net merchant change (Rs) | Plan (s) | Apply (s) | Violations before → after | Reconciler clean after (s) | Re-plan finds |",
            "|---|---|---|---|---|---|---|---|---|---|---|---|---|"]
    for r in e7:
        out.append(f"| `{r['fault']}` | {r['verdict']} | {r['detect_s']} | {r['payments_by_version']} | {r['fee_adjustments']} | {r['duplicate_reversals']} | "
                   f"{int(r['customer_refunds_minor']) / 100:,.2f} | {int(r['merchant_delta_minor']) / 100:,.2f} | {r['plan_s']} | {r['apply_s']} | "
                   f"{r['violations_before']} → {r['violations_after']} | {r['clean_after_s']} | {r['replan_findings']} |")
    out.append("")

e8 = rows("e8_online_migration.csv")
if e8:
    r = e8[-1]
    out += ["**E8: online schema migration under load**", "",
            "| Live payments rows | Load (req/s) | Migrations | SQL time (ms) | Charges during deploy | Failed | Lost | 5xx | p99 (ms) |",
            "|---|---|---|---|---|---|---|---|---|",
            f"| {int(r['payments_rows']):,} | {r['rate']} | {r['applied'].replace(';', ', ')} | {r['migration_sql_ms']} | {r['keys']} | {r['failed']} | {r['lost']} | {r['http_5xx']} | {r['p99_ms']} |", ""]

e4 = rows("e4_hpa_ramp.csv")
if e4:
    out += ["**E4: load ramp and the HPA** (API container CPU limit lowered for the run so the API pods, not PostgreSQL, "
            "saturate first on one laptop; the first pair is the earlier run at the normal limit, where two pods never saturated)", "",
            "| Condition | API CPU limit | Ramp | First scale-out (s) | Max replicas | Charges | Failed | Lost | p50 (ms) | p99 (ms) |",
            "|---|---|---|---|---|---|---|---|---|---|"]
    for lim in sorted({r.get("api_cpu_limit") or "500m" for r in e4}, key=lambda x: -int(x.rstrip("m"))):
        for c in ("hpa", "fixed"):
            r = last(e4, condition=c, api_cpu_limit=lim)
            if r:
                label = "HPA (CPU 60%, 2-5)" if c == "hpa" else "ablation: fixed 2 replicas"
                out.append(f"| {label} | {lim} | {r['from_rate']}→{r['to_rate']} req/s over {r['ramp']} | {r['first_scale_out_s']} | {r['max_replicas']} | {r['keys']} | {r['failed']} | {r['lost']} | {r['p50_ms']} | {r['p99_ms']} |")
    out.append("")

e5 = rows("e5_retries.csv")
if e5:
    out += ["**E5: client retries with the same idempotency key**", "",
            "| Condition | Retry share | Charges | Replays answered from the ledger | Duplicate payments |", "|---|---|---|---|---|"]
    for c in ("idempotency-on", "idempotency-off"):
        for f in ("0.10", "0.30"):
            r = last(e5, condition=c, retry_frac=f)
            if r:
                label = "idempotency on" if c == "idempotency-on" else "ablation: idempotency off"
                out.append(f"| {label} | {float(f):.0%} | {r['keys']} | {r['replays']} | {r['duplicated']} |")
    out.append("")

print("\n".join(out))
