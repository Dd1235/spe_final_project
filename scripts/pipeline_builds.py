#!/usr/bin/env python3
"""Export the Jenkins job's builds to results/pipeline_builds.csv: trigger, commit, gate verdict and reason.

    JENKINS_USER=admin JENKINS_TOKEN=... scripts/pipeline_builds.py [job]
"""
import base64
import csv
import json
import os
import pathlib
import re
import sys
import urllib.request

URL = os.environ.get("JENKINS_URL", "http://localhost:8080")
JOB = sys.argv[1] if len(sys.argv) > 1 else "tally"
AUTH = base64.b64encode(f"{os.environ['JENKINS_USER']}:{os.environ['JENKINS_TOKEN']}".encode()).decode()
OUT = pathlib.Path(__file__).resolve().parent.parent / "results" / "pipeline_builds.csv"


def get(path, raw=False):
    req = urllib.request.Request(URL + path, headers={"Authorization": "Basic " + AUTH})
    with urllib.request.urlopen(req, timeout=30) as r:  # nosec B310: fixed local Jenkins URL
        body = r.read().decode()
    return body if raw else json.loads(body)


builds = get(f"/job/{JOB}/api/json?tree=builds[number]")["builds"]
rows = []
for b in sorted(builds, key=lambda b: b["number"]):
    n = b["number"]
    d = get(f"/job/{JOB}/{n}/wfapi/describe")
    log = get(f"/job/{JOB}/{n}/consoleText", raw=True)
    trigger = "GitHub push" if "Started by GitHub push" in log else "manual"
    sha = (re.search(r"\b(?:image_tag|SHA)[=:]\s*\"?([0-9a-f]{7})\b", log) or re.search(r"deepya123/tally:([0-9a-f]{7})", log))
    stages = {s["name"]: s["status"] for s in d["stages"]}
    verdict = re.findall(r'"verdict": "(\w+)"', log)
    reason = re.findall(r"\+ reason='([^']*)'", log)
    failed = next((s["name"] for s in d["stages"] if s["status"] == "FAILED" and s["name"] not in ("Roll back", "Promote")), "")
    if stages.get("Promote") == "SUCCESS":
        outcome = "promoted"
    elif failed:
        outcome = f"failed in {failed}"
    elif stages.get("Roll back") in ("SUCCESS", "FAILED"):
        outcome = "rolled back by the gate"
    else:
        outcome = "stopped before canary"
    rows.append({
        "build": n, "trigger": trigger, "commit": sha.group(1) if sha else "",
        "result": d["status"], "outcome": outcome,
        "gate_verdict": verdict[-1] if verdict else "",
        "reason": reason[-1] if reason else "",
        "duration_s": d["durationMillis"] // 1000,
        "canary_analysis_s": next((s["durationMillis"] // 1000 for s in d["stages"] if s["name"] == "Canary analysis"), ""),
    })
with OUT.open("w", newline="") as f:
    w = csv.DictWriter(f, fieldnames=list(rows[0]))
    w.writeheader()
    w.writerows(rows)
for r in rows:
    print(r)
