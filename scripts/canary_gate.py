#!/usr/bin/env python3
"""Invariant-gated canary analysis.

Reads Elasticsearch for the canary's version (app_version = image tag) and decides whether to
promote it. The canary FAILS if, after the analysis window:
  * the reconciler reported any invariant violation (I1-I4) for rows written by the canary,
  * the canary served fewer than --min-requests (no traffic means no evidence), or
  * the canary's 5xx rate exceeds the stable pods' rate by more than --max-5xx-delta, or
  * the canary is slower than stable in most time buckets (below).
The 5xx and latency checks compare the canary with the stable pods over the same window and the
same traffic (the baseline idea from Netflix's Kayenta), so a slow node or a busy database moves
both sides at once. Health checks play no part: the seeded bugs keep every probe green.

Latency is compared bucket by bucket, not as one p99 per side. The window is cut into --bucket
second slices; a slice counts against the canary when its p99 there exceeds
max(--max-p99-ratio x stable p99, stable p99 + --min-p99-delta-ms) in the same slice, and the
canary fails when at least half of the slices where both sides served --min-bucket-requests (and
at least --min-slow-buckets of them) count against it. Its first --warmup seconds are left out.
One p99 over the whole window is decided by when the canary's requests happened to fall: a canary
that starts during a database stall that also slows stable, or that serves a smaller share of
traffic during a spike, has a worse whole-window p99 with identical code.

It checks every --poll seconds and fails fast: on the first invariant violation at once, and on
5xx or latency once the canary has served --fast-requests payment requests.
Exit code 0 = promote, 1 = roll back. Prints one JSON verdict line at the end.
"""
import argparse
import json
import sys
import time
import urllib.request


def es(url, index, body):
    req = urllib.request.Request(f"{url}/{index}/_search", data=json.dumps(body).encode(),
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=15) as r:
        return json.load(r)


def invariants(a, since_ms):
    body = {
        "size": 0,
        "query": {"bool": {"filter": [
            {"term": {"msg": "invariant_check"}},
            {"term": {"app_version": a.version}},
            {"range": {"@timestamp": {"gte": since_ms, "lte": a.until_ms or "now", "format": "epoch_millis"}}},
        ]}},
        "aggs": {"inv": {"terms": {"field": "invariant", "size": 20},
                         "aggs": {"violations": {"max": {"field": "violations"}},
                                  "checked": {"max": {"field": "checked"}}}}},
    }
    out = {}
    for b in es(a.es, a.index, body)["aggregations"]["inv"]["buckets"]:
        out[b["key"]] = {"violations": int(b["violations"]["value"] or 0), "checked": int(b["checked"]["value"] or 0)}
    return out


def http_stats(a, since_ms):
    body = {
        "size": 0,
        "query": {"bool": {"filter": [
            {"term": {"msg": "http_request"}},
            {"term": {"service": "payments-api"}},
            {"term": {"route": "POST /v1/payments"}},
            {"range": {"@timestamp": {"gte": since_ms, "lte": a.until_ms or "now", "format": "epoch_millis"}}},
        ]}},
        "aggs": {k: {"filter": f,
                     "aggs": {"e5": {"filter": {"range": {"status": {"gte": 500}}}},
                              "first": {"min": {"field": "@timestamp"}},
                              "p99": {"percentiles": {"field": "latency_ms", "percents": [99]}},
                              "t": {"date_histogram": {"field": "@timestamp", "fixed_interval": f"{a.bucket}s"},
                                    "aggs": {"p99": {"percentiles": {"field": "latency_ms", "percents": [99]}}}}}}
                 for k, f in (("canary", {"term": {"app_version": a.version}}),
                              ("stable", {"bool": {"must_not": {"term": {"app_version": a.version}}}}))},
    }
    aggs = es(a.es, a.index, body)["aggregations"]

    def side(k):
        n, e = aggs[k]["doc_count"], aggs[k]["e5"]["doc_count"]
        p99 = list(aggs[k]["p99"]["values"].values())[0]
        buckets = {b["key"]: (b["doc_count"], list(b["p99"]["values"].values())[0]) for b in aggs[k]["t"]["buckets"]}
        return {"requests": n, "errors_5xx": e, "rate_5xx": (e / n) if n else 0.0, "p99_ms": p99,
                "first_ms": aggs[k]["first"]["value"], "buckets": buckets}
    return side("canary"), side("stable")


def latency_buckets(a, canary, stable):
    """Pairs the two sides' time buckets; returns (paired, slow) lists of (start_ms, canary p99, stable p99)."""
    first = canary.get("first_ms")
    if first is None:
        return [], []
    paired, slow = [], []
    for start, (cn, cp) in sorted(canary.get("buckets", {}).items()):
        if start < first + a.warmup * 1000:
            continue
        sn, sp = stable.get("buckets", {}).get(start, (0, None))
        if cn < a.min_bucket_requests or sn < a.min_bucket_requests or cp is None or sp is None:
            continue
        paired.append((start, cp, sp))
        if cp > max(a.max_p99_ratio * sp, sp + a.min_p99_delta_ms):
            slow.append((start, cp, sp))
    return paired, slow


def versus_stable(a, canary, stable):
    out = []
    if canary["rate_5xx"] > stable["rate_5xx"] + a.max_5xx_delta:
        out.append(f"5xx rate {canary['rate_5xx']:.2%} vs stable {stable['rate_5xx']:.2%}")
    paired, slow = latency_buckets(a, canary, stable)
    if len(slow) >= a.min_slow_buckets and 2 * len(slow) >= len(paired):
        worst = max(slow, key=lambda x: x[1] / max(x[2], 0.001))
        out.append(f"p99 latency above stable in {len(slow)} of {len(paired)} {a.bucket}s buckets "
                   f"(worst {worst[1]:.1f} ms vs {worst[2]:.1f} ms)")
    return out


def summary(side):
    return {k: v for k, v in side.items() if k not in ("buckets", "first_ms")}


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--version", required=True, help="canary image tag / app_version")
    p.add_argument("--since-ms", type=int, required=True, help="canary start (epoch ms)")
    p.add_argument("--es", default="http://localhost:9200")
    p.add_argument("--index", default="tally-logs-*")
    p.add_argument("--window", type=int, default=180, help="analysis window, seconds")
    p.add_argument("--poll", type=int, default=15)
    p.add_argument("--min-requests", type=int, default=30)
    p.add_argument("--max-5xx-delta", type=float, default=0.01)
    p.add_argument("--max-p99-ratio", type=float, default=2.0)
    p.add_argument("--min-p99-delta-ms", type=float, default=15.0)
    p.add_argument("--until-ms", type=int, default=0, help="end of the data to read (replaying a past canary from its logs)")
    p.add_argument("--bucket", type=int, default=10, help="latency comparison bucket, seconds")
    p.add_argument("--warmup", type=int, default=15, help="seconds of the canary's first traffic left out of the latency check")
    p.add_argument("--min-bucket-requests", type=int, default=10)
    p.add_argument("--min-slow-buckets", type=int, default=3)
    p.add_argument("--fast-requests", type=int, default=200,
                   help="canary requests needed before 5xx/latency can fail the canary early")
    a = p.parse_args()

    deadline = time.time() + a.window
    verdict, reasons, inv, canary, stable = "promote", [], {}, {}, {}
    while True:
        try:
            inv = invariants(a, a.since_ms)
            canary, stable = http_stats(a, a.since_ms)
        except Exception as e:  # ES hiccup: keep waiting, decide at the end
            print(f"  elasticsearch query failed: {e}", file=sys.stderr)
        bad = {k: v for k, v in inv.items() if v["violations"] > 0}
        left = max(0, int(deadline - time.time()))
        print(f"  [{a.version}] canary requests={canary.get('requests', 0)} 5xx={canary.get('errors_5xx', 0)} "
              f"| invariants checked={sorted(inv)} violations={bad or 'none'} | {left}s left", flush=True)
        if bad:
            reasons.append("invariant violations: " + ", ".join(f"{k}={v['violations']}" for k, v in sorted(bad.items())))
            break
        if canary.get("requests", 0) >= a.fast_requests and stable.get("requests", 0) >= a.fast_requests:
            reasons += versus_stable(a, canary, stable)
            if reasons:
                break
        if left == 0:
            break
        time.sleep(min(a.poll, left))

    if not reasons:
        if canary.get("requests", 0) < a.min_requests:
            reasons.append(f"canary served {canary.get('requests', 0)} payment requests (< {a.min_requests}); no evidence")
        if not inv:
            reasons.append("no reconciler results for this version")
        if canary and stable:
            reasons += versus_stable(a, canary, stable)
    if reasons:
        verdict = "rollback"

    print(json.dumps({"verdict": verdict, "version": a.version, "reasons": reasons,
                      "invariants": inv, "canary": summary(canary), "stable": summary(stable)}))
    sys.exit(0 if verdict == "promote" else 1)


if __name__ == "__main__":
    main()
