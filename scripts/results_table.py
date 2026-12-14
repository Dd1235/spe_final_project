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
    out += ["**E2: chaos, one random pod SIGKILLed every 30 s**", "",
            "| Condition | Minutes | Pods killed | Charges | Lost | Duplicated | Events never projected | Max outbox lag (ms) |",
            "|---|---|---|---|---|---|---|---|"]
    for c in ("outbox", "direct"):
        r = last(e2, condition=c)
        if r:
            label = "transactional outbox" if c == "outbox" else "ablation: publish to Kafka after commit"
            out.append(f"| {label} | {r['minutes']} | {r['pods_killed']} | {r['keys']} | {r['lost']} | {r['duplicated']} | {r['events_lost']} | {r['outbox_lag_max_ms']} |")
    out.append("")

e3 = rows("e3_bug_detection.csv")
if e3:
    out += ["**E3: demo bugs in the canary (invariant gate)**", "",
            "| Bug | Runs | Rolled back | Detection after canary ready (s), median [min-max] | Rollback (s) | Canary payments before rollback (median) | Invariant |",
            "|---|---|---|---|---|---|---|"]
    ng = rows("e3_no_gate.csv")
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
    if ng:
        out += ["", "Ablation, health-check-only pipeline (the bug is promoted to 100% of traffic):", "",
                "| Bug | Minutes at 100% | Rate (req/s) | Payments written by the bug | Bad payments |", "|---|---|---|---|---|"]
        for r in ng:
            out.append(f"| {r['bug']} | {r['minutes']} | {r['rate']} | {r['bug_payments']} | {r['bad_payments']} |")
    out.append("")

e4 = rows("e4_hpa_ramp.csv")
if e4:
    out += ["**E4: load ramp and the HPA**", "",
            "| Condition | Ramp | First scale-out (s) | Max replicas | Charges | Failed | Lost | p50 (ms) | p99 (ms) |",
            "|---|---|---|---|---|---|---|---|---|"]
    for c in ("hpa", "fixed"):
        r = last(e4, condition=c)
        if r:
            label = "HPA (CPU 60%, 2-5)" if c == "hpa" else "ablation: fixed 2 replicas"
            out.append(f"| {label} | {r['from_rate']}→{r['to_rate']} req/s over {r['ramp']} | {r['first_scale_out_s']} | {r['max_replicas']} | {r['keys']} | {r['failed']} | {r['lost']} | {r['p50_ms']} | {r['p99_ms']} |")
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
