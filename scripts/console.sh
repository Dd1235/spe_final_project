#!/usr/bin/env bash
# Starts the Tally operator console on http://127.0.0.1:8099 (see tools/console).
# Needs kubectl (context "tally"), cosign and ansible-playbook on PATH, and ELK and Jenkins running locally.
set -euo pipefail
cd "$(dirname "$0")/.."
export TALLY_REPO="$PWD"
if [[ -z ${JENKINS_TOKEN:-} && -r "$HOME/.jenkins/secrets/initialAdminPassword" ]]; then
  JENKINS_TOKEN=$(cat "$HOME/.jenkins/secrets/initialAdminPassword")
  export JENKINS_TOKEN
fi
exec go run ./tools/console "$@"
