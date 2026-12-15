# Evaluation demo (about 10 minutes)

## Before the evaluation

```bash
colima start                                     # Docker
brew services start jenkins-lts
cd ansible && ansible-playbook site.yml          # cluster, Vault, ELK, Filebeat, Postgres, Kafka, app (idempotent)
ansible-playbook loadgen.yml -e loadgen_rate=50 -e loadgen_duration=40m
minikube -p tally service payments-api -n tally --url   # keep this terminal open; prints the status page URL
ngrok http 127.0.0.1:8080 --url=<your-ngrok-domain>    # webhook
```

Open in the browser: the status page URL, Kibana http://localhost:5601/app/dashboards#/view/tally-ops,
Jenkins http://localhost:8080/job/tally/.

Vault runs in dev mode (in memory). After a laptop restart run `ansible-playbook site.yml` again before anything
else; it re-creates the Vault configuration and the pods pick up fresh credentials.

If a pod or migration Job exits with "database credentials not rendered by Vault Agent (is the injector webhook
healthy?)", the injector's self-signed webhook certificate was rejected (its log shows `tls: bad certificate`). The
webhook's failure policy is Ignore, so pods are still created, just without the Vault sidecar. Replace the injector
pod; it generates a new CA and re-registers it. On one node, `rollout restart` cannot schedule the new pod beside the
old one because of the chart's anti-affinity, so delete the pod instead:

```bash
kubectl --context tally -n vault delete pod -l app.kubernetes.io/name=vault-agent-injector
```

## 1. The running system (1 min)

- Status page: version (git SHA), pod name, the last 20 payments, merchant balances. Refresh a few times: the pod
  name changes, because the Service balances across replicas.
- Kibana *Tally ops*: payments per version, latency, invariants all at 0, HPA pod count.
- `kubectl --context tally -n tally get pods -L version,track`

## 2. A normal release (3 min)

1. Edit the `Banner` constant in `internal/httpapi/httpapi.go`, commit, `git push`.
2. GitHub webhook → Jenkins starts. Walk through the stages: scans, tests, Trivy, push to Docker Hub.
3. *Deploy canary*: one pod of the new SHA joins the two stable pods (`-L version,track` shows it).
4. *Canary analysis* prints the canary's request count and invariant results every 15 s; verdict `promote`.
5. *Promote*: rolling update (`maxUnavailable: 0`, `preStop` sleep, graceful drain). Refresh the status page:
   the new text, served by new pods, with no error page in between. Kibana's 5xx counter stays at 0 and the
   load generator reports 0 failed requests.

## 3. A bad release that passes every test (3 min)

```bash
git merge --no-ff origin/demo/fee-rounding-bug -m "Merge large-ticket pricing" && git push
```

- Jenkins: all tests and scans pass; the canary goes live; liveness and readiness probes stay green.
- Within about 20-30 seconds the reconciler logs `I3` violations for the canary's SHA (Kibana: *Invariants by
  app_version*). The gate fails, Jenkins scales the canary to 0 and the build goes red. Kibana's *Deploy
  events* panel shows the `rollback` with its reason.
- Undo for the next demo: `git revert -m 1 HEAD && git push` (this build promotes normally).

`demo/idempotency-bypass` works the same way and trips `I4` (duplicate charges that only happen when a client
retry lands on a different pod).

**Repair what it wrote (1 min).** The failed build archived `remediation-plan.txt`, a dry run: how many payments the
bad SHA wrote, which fees were wrong, which charges were duplicates, and the money involved. Apply it after review:

```bash
cd ansible && ansible-playbook remediate.yml -e bad_version=<bad sha> -e remediate_apply=true \
  -e remediate_reason="demo incident, approved by <name>"
```

Within one reconciler cycle Kibana shows the canary SHA's `I3`/`I4` violations back at 0. Running the same command again
applies nothing (`skipped` equals the earlier `applied`).

## 4. Autoscaling (1 min)

```bash
cd ansible && ansible-playbook loadgen.yml -e loadgen_name=burst -e loadgen_rate=50 \
  -e loadgen_ramp_to=400 -e loadgen_ramp_for=3m -e loadgen_duration=5m
kubectl --context tally -n tally get hpa payments-api -w
```

The HPA (container CPU target 60%, 2 to 5 replicas) adds pods; Kibana's *pods serving* panel follows.

## 5. Vault (1 min)

```bash
kubectl --context tally -n tally get deploy payments-api -o yaml | grep -iE 'password|DATABASE_URL' -A1   # no password anywhere
kubectl --context tally -n tally exec deploy/payments-api -c vault-agent -- cat /vault/secrets/db.json # short-lived user
kubectl --context tally -n tally exec postgres-0 -c postgres -- psql -U postgres -d tally \
  -c "select rolname, rolvaliduntil from pg_roles where rolname like 'v-%'"                          # expiry in 1 h
```

Each service has its own Kubernetes service account, Vault role and policy, and a Postgres group role with only
the grants it needs (`migrations/0002_roles.sql`).

## 6. Results (1 min)

Show the tables in the README (`results/*.csv`), especially the seeded-bug benchmark: which layer catches which kind
of bug, and that clean releases are not rolled back. To regenerate a table: `python3 scripts/results_table.py`.
