#!/usr/bin/env python3
"""Invariant-gated canary analysis.

Reads Elasticsearch for the canary's version (app_version = image tag) and decides whether to
promote it. The canary FAILS if, after the analysis window:
  * the reconciler reported any invariant violation (I1-I4) for rows written by the canary,
  * the canary served fewer than --min-requests (no traffic means no evidence), or
  * the canary's 5xx rate exceeds the stable pods' rate by more than --max-5xx-delta.
Health checks play no part: the demo bugs keep every probe green.

It checks every --poll seconds and fails fast on the first violation.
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
            {"range": {"@timestamp": {"gte": since_ms, "format": "epoch_millis"}}},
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
            {"range": {"@timestamp": {"gte": since_ms, "format": "epoch_millis"}}},
        ]}},
        "aggs": {"canary": {"filter": {"term": {"app_version": a.version}},
                            "aggs": {"e5": {"filter": {"range": {"status": {"gte": 500}}}},
                                     "p99": {"percentiles": {"field": "latency_ms", "percents": [99]}}}},
                 "stable": {"filter": {"bool": {"must_not": {"term": {"app_version": a.version}}}},
                            "aggs": {"e5": {"filter": {"range": {"status": {"gte": 500}}}},
                                     "p99": {"percentiles": {"field": "latency_ms", "percents": [99]}}}}},
    }
    aggs = es(a.es, a.index, body)["aggregations"]

    def side(k):
        n, e = aggs[k]["doc_count"], aggs[k]["e5"]["doc_count"]
        p99 = list(aggs[k]["p99"]["values"].values())[0]
        return {"requests": n, "errors_5xx": e, "rate_5xx": (e / n) if n else 0.0, "p99_ms": p99}
    return side("canary"), side("stable")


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
        if left == 0:
            break
        time.sleep(min(a.poll, left))

    if not reasons:
        if canary.get("requests", 0) < a.min_requests:
            reasons.append(f"canary served {canary.get('requests', 0)} payment requests (< {a.min_requests}); no evidence")
        if not inv:
            reasons.append("no reconciler results for this version")
        if canary and stable and canary["rate_5xx"] > stable["rate_5xx"] + a.max_5xx_delta:
            reasons.append(f"5xx rate {canary['rate_5xx']:.2%} vs stable {stable['rate_5xx']:.2%}")
    if reasons:
        verdict = "rollback"

    print(json.dumps({"verdict": verdict, "version": a.version, "reasons": reasons,
                      "invariants": inv, "canary": canary, "stable": stable}))
    sys.exit(0 if verdict == "promote" else 1)


if __name__ == "__main__":
    main()
