#!/usr/bin/env python3
"""Generates elk/kibana/tally-dashboard.ndjson: the "Tally ops" dashboard, its visualizations
and the tally-logs-* data view. Ansible (role elk) imports the file into Kibana.

    python3 scripts/kibana_dashboard.py            # regenerate the ndjson
"""
import json
import pathlib

INDEX = "tally-logs"
OUT = pathlib.Path(__file__).resolve().parent.parent / "elk" / "kibana" / "tally-dashboard.ndjson"


def source(query):
    return {"searchSourceJSON": json.dumps({
        "query": {"query": query, "language": "kuery"}, "filter": [],
        "indexRefName": "kibanaSavedObjectMeta.searchSourceJSON.index"})}


REF = [{"name": "kibanaSavedObjectMeta.searchSourceJSON.index", "type": "index-pattern", "id": INDEX}]


def date_hist(i="2", interval="auto"):
    return {"id": i, "enabled": True, "type": "date_histogram", "schema": "segment",
            "params": {"field": "@timestamp", "useNormalizedEsInterval": True, "interval": interval,
                       "drop_partials": False, "min_doc_count": 1, "extended_bounds": {}}}


def terms(field, i="3", schema="group", size=8, order_by="1"):
    return {"id": i, "enabled": True, "type": "terms", "schema": schema,
            "params": {"field": field, "size": size, "order": "desc", "orderBy": order_by,
                       "otherBucket": False, "missingBucket": False}}


def metric(kind, field=None, i="1", **extra):
    p = {"field": field} if field else {}
    p.update(extra)
    return {"id": i, "enabled": True, "type": kind, "schema": "metric", "params": p}


def line(vid, title, query, aggs, y_title, chart="line"):
    series = [{"show": True, "type": chart, "mode": "normal" if chart == "line" else "stacked",
               "data": {"label": y_title, "id": a["id"]}, "valueAxis": "ValueAxis-1",
               "drawLinesBetweenPoints": True, "lineWidth": 2, "interpolate": "linear", "showCircles": True}
              for a in aggs if a["schema"] == "metric"]
    params = {
        "type": chart, "grid": {"categoryLines": False},
        "categoryAxes": [{"id": "CategoryAxis-1", "type": "category", "position": "bottom", "show": True,
                          "style": {}, "scale": {"type": "linear"},
                          "labels": {"show": True, "filter": True, "truncate": 100}, "title": {}}],
        "valueAxes": [{"id": "ValueAxis-1", "name": "LeftAxis-1", "type": "value", "position": "left",
                       "show": True, "style": {}, "scale": {"type": "linear", "mode": "normal"},
                       "labels": {"show": True, "rotate": 0, "filter": False, "truncate": 100},
                       "title": {"text": y_title}}],
        "seriesParams": series, "addTooltip": True, "addLegend": True, "legendPosition": "right",
        "times": [], "addTimeMarker": False, "detailedTooltip": True,
        "thresholdLine": {"show": False, "value": 10, "width": 1, "style": "full", "color": "#E7664C"},
        "labels": {}, "palette": {"type": "palette", "name": "default"}, "isVis": True,
        "fittingFunction": "linear", "radiusRatio": 9,
    }
    return vis(vid, title, chart, query, aggs, params)


def table(vid, title, query, aggs):
    params = {"perPage": 10, "showPartialRows": False, "showMetricsAtAllLevels": False,
              "showTotal": False, "totalFunc": "sum", "percentageCol": "", "autoFitRowToContent": False}
    return vis(vid, title, "table", query, aggs, params)


def metric_vis(vid, title, query, aggs):
    params = {"addTooltip": True, "addLegend": False, "type": "metric", "metric": {
        "percentageMode": False, "useRanges": False, "colorSchema": "Green to Red", "metricColorMode": "None",
        "colorsRange": [{"from": 0, "to": 10000}], "labels": {"show": True}, "invertColors": False,
        "style": {"bgFill": "#000", "bgColor": False, "labelColor": False, "subText": "", "fontSize": 48}}}
    return vis(vid, title, "metric", query, aggs, params)


def vis(vid, title, kind, query, aggs, params):
    return {"id": vid, "type": "visualization", "references": REF, "attributes": {
        "title": title, "description": "", "uiStateJSON": "{}", "version": 1,
        "visState": json.dumps({"title": title, "type": kind, "aggs": aggs, "params": params}),
        "kibanaSavedObjectMeta": source(query)}}


PAY = 'msg:"http_request" and route:"POST /v1/payments"'
objects = [
    {"id": INDEX, "type": "index-pattern", "references": [],
     "attributes": {"title": "tally-logs-*", "timeFieldName": "@timestamp", "name": "Tally logs"}},

    metric_vis("tally-headline", "Last 15 min: payments, 5xx, invariant violations, replays", "", [
        metric("count", i="1", customLabel="log lines"),
        {"id": "2", "enabled": True, "type": "filtered_metric", "schema": "metric", "params": {
            "customLabel": "payments", "customMetric": metric("count", i="2-m"),
            "customBucket": {"id": "2-b", "enabled": True, "type": "filter", "params": {"filter": {"query": PAY, "language": "kuery"}}}}},
        {"id": "3", "enabled": True, "type": "filtered_metric", "schema": "metric", "params": {
            "customLabel": "5xx", "customMetric": metric("count", i="3-m"),
            "customBucket": {"id": "3-b", "enabled": True, "type": "filter", "params": {"filter": {"query": "status >= 500", "language": "kuery"}}}}},
        {"id": "4", "enabled": True, "type": "filtered_metric", "schema": "metric", "params": {
            "customLabel": "max invariant violations", "customMetric": metric("max", "violations", i="4-m"),
            "customBucket": {"id": "4-b", "enabled": True, "type": "filter", "params": {"filter": {"query": 'msg:"invariant_check"', "language": "kuery"}}}}},
        {"id": "5", "enabled": True, "type": "filtered_metric", "schema": "metric", "params": {
            "customLabel": "idempotent replays", "customMetric": metric("count", i="5-m"),
            "customBucket": {"id": "5-b", "enabled": True, "type": "filter", "params": {"filter": {"query": "retried:true", "language": "kuery"}}}}},
    ]),

    line("tally-payments-rate", "Payments per interval by app_version", PAY,
         [metric("count"), date_hist(), terms("app_version")], "payments"),
    line("tally-latency", "Payment latency p50 / p99 (ms) by app_version", PAY,
         [metric("percentiles", "latency_ms", percents=[50, 99]), date_hist(), terms("app_version", order_by="_key")], "ms"),
    line("tally-status", "HTTP status codes (payments)", PAY,
         [metric("count"), date_hist(), terms("status", order_by="_key")], "requests", chart="histogram"),
    line("tally-invariants", "Invariant violations by invariant (should stay at 0)", 'msg:"invariant_check"',
         [metric("max", "violations"), date_hist(), terms("invariant", size=10, order_by="_key")], "violations"),
    table("tally-invariants-by-version", "Invariants by app_version (max violations / rows checked)", 'msg:"invariant_check"',
          [metric("max", "violations", customLabel="violations"), metric("max", "checked", i="4", customLabel="checked"),
           terms("app_version", i="2", schema="bucket", size=10), terms("invariant", i="3", schema="bucket", size=10, order_by="_key")]),
    line("tally-replays", "Idempotent replays (retried requests answered from the ledger)", PAY + " and retried:true",
         [metric("count"), date_hist()], "replays"),
    line("tally-pods", "payments-api pods serving (HPA)", 'msg:"heartbeat" and service:"payments-api"',
         [metric("cardinality", "pod"), date_hist(interval="30s"), terms("app_version")], "pods"),
    line("tally-outbox", "Outbox lag (ms) and events published", 'msg:"relay_stats"',
         [metric("max", "outbox_lag_ms"), metric("sum", "published", i="4"), date_hist()], "value"),
    table("tally-deploys", "Deploy events from Jenkins (canary, promote, rollback)", 'msg:"deploy_event"',
          [metric("count", customLabel="events"), terms("event", i="2", schema="bucket", size=10),
           terms("app_version", i="3", schema="bucket", size=20), terms("build", i="4", schema="bucket", size=20)]),
    line("tally-loadgen", "Load generator: lost / duplicated payments (cumulative)", 'msg:"loadgen_stats"',
         [metric("max", "lost_total"), metric("max", "duplicated_total", i="4"), date_hist()], "payments"),
    line("tally-holds", "Two-step payments: authorized, captured, voided (per interval)",
         'msg:"http_request" and payment_status:(authorized or captured or voided) and not retried:true',
         [metric("count"), date_hist(), terms("payment_status", order_by="_key")], "payments", chart="histogram"),
    line("tally-expired", "Holds expired by the sweep", 'msg:"holds_expired"',
         [metric("sum", "count"), date_hist()], "holds"),
    table("tally-remediation", "Remediation: blast radius (dry runs) and repairs applied, by bad release",
          'msg:"remediation_plan" or msg:"remediation_applied"',
          [metric("max", "payments_by_version", customLabel="payments by release"),
           metric("max", "fee_adjustments", i="5", customLabel="fee adjustments"),
           metric("max", "duplicate_reversals", i="6", customLabel="duplicates reversed"),
           metric("max", "applied", i="7", customLabel="applied"),
           terms("bad_version", i="2", schema="bucket", size=20), terms("msg", i="3", schema="bucket", size=2, order_by="_key")]),
]

layout = [  # (id, x, y, w, h)
    ("tally-headline", 0, 0, 48, 7),
    ("tally-payments-rate", 0, 7, 24, 12), ("tally-latency", 24, 7, 24, 12),
    ("tally-invariants", 0, 19, 24, 12), ("tally-invariants-by-version", 24, 19, 24, 12),
    ("tally-status", 0, 31, 16, 11), ("tally-replays", 16, 31, 16, 11), ("tally-pods", 32, 31, 16, 11),
    ("tally-deploys", 0, 42, 24, 12), ("tally-outbox", 24, 42, 12, 12), ("tally-loadgen", 36, 42, 12, 12),
    ("tally-holds", 0, 54, 32, 11), ("tally-expired", 32, 54, 16, 11),
    ("tally-remediation", 0, 65, 48, 10),
]
panels, refs = [], []
for n, (vid, x, y, w, h) in enumerate(layout, 1):
    panels.append({"type": "visualization", "gridData": {"x": x, "y": y, "w": w, "h": h, "i": str(n)},
                   "panelIndex": str(n), "embeddableConfig": {}, "panelRefName": f"panel_{n}"})
    refs.append({"name": f"panel_{n}", "type": "visualization", "id": vid})

objects.append({"id": "tally-ops", "type": "dashboard", "references": refs, "attributes": {
    "title": "Tally ops", "description": "Payments, latency, invariants per release, deploys and HPA",
    "panelsJSON": json.dumps(panels), "optionsJSON": json.dumps({"useMargins": True, "hidePanelTitles": False}),
    "timeRestore": True, "timeFrom": "now-30m", "timeTo": "now",
    "refreshInterval": {"pause": False, "value": 10000}, "version": 1,
    "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps({"query": {"query": "", "language": "kuery"}, "filter": []})}}})

OUT.parent.mkdir(parents=True, exist_ok=True)
OUT.write_text("".join(json.dumps(o) + "\n" for o in objects))
print(f"wrote {OUT} ({len(objects)} objects)")
