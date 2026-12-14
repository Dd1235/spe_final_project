#!/usr/bin/env bash
# Sends a deploy event to Logstash (http input) so Kibana can show it next to the app logs.
#   scripts/post_event.sh <event> <version> [key=value ...]
# event: canary_started | promoted | rollback | build_failed
set -uo pipefail
event=$1; version=$2; shift 2
extra=""
for kv in "$@"; do extra+=",\"${kv%%=*}\":\"${kv#*=}\""; done
body="{\"msg\":\"deploy_event\",\"event\":\"$event\",\"app_version\":\"$version\",\"ts\":\"$(date -u +%Y-%m-%dT%H:%M:%S.000Z)\",\"build\":\"${BUILD_NUMBER:-manual}\"$extra}"
curl -fsS -m 5 -XPOST -H 'Content-Type: application/json' "${LOGSTASH_HTTP:-http://localhost:8095}" -d "$body" >/dev/null \
  && echo "event $event ($version) sent to Logstash" || echo "warning: could not send $event event to Logstash" >&2
exit 0
