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

Then start the operator console and open http://127.0.0.1:8099:

```bash
scripts/console.sh        # needs kubectl, cosign and ansible-playbook on PATH; reads the Jenkins password from ~/.jenkins
```

Every step below can be shown from the console without a terminal; the commands are kept here for when a TA asks
how it works underneath. Its overview has an "If the TA asks…" list that jumps to the right place:

| Question | Console |
|---|---|
| Show a payment and its double-entry postings | Payments & ledger → Send, then the ledger view (entries, postings summing to 0, outbox → Kafka → projector times) |
| What if the client retries? | "Retry same request" → 200, `Idempotent-Replayed`; "Same key, different amount" → 422 |
| Authorize and capture | Mode "authorize only", then Capture with a smaller amount: one entry returns the rest to the customer |
| Which version is live, what did the pipeline do? | Header chips; Releases & gate → Jenkins runs with every stage, deploy events, "Run the pipeline now" |
| How does the gate decide? | Releases & gate → traffic per release and track (requests, 5xx, p50/p99) and invariants per release |
| Kill a pod under load | Cluster & load → Start load, then Kill on any Tally pod; lost/duplicated stay 0 |
| HPA | Cluster & load → load at 300+ req/s; the autoscaler line shows CPU and replicas |
| Vault | Vault & signing → each service's current PostgreSQL role and when it expires |
| Unsigned image | Vault & signing → admission dry runs (signed admitted; unsigned, foreign refused; key export refused) and "Verify the running image" |

Also open: the status page (link in the console header), Kibana http://localhost:5601/app/dashboards#/view/tally-ops,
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

**Expired database credentials.** If the laptop sleeps for longer than the one-hour database lease, the VM is
frozen with it: Vault Agent's renewal timers (monotonic clock) have not fired when the VM resumes, but PostgreSQL
expires the role by wall-clock time. Services then log `password authentication failed`, the reconciler stops
reporting, and the pipeline's preflight (`scripts/preflight.sh`) refuses to deploy a canary rather than let the gate
roll it back for lack of evidence (which is what builds #8 and #9 did before the preflight existed). New pods get new
leases:

```bash
kubectl --context tally -n tally rollout restart deploy/payments-api deploy/outbox-relay deploy/balance-projector deploy/reconciler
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

## 6. Signed images only (1 min)

Jenkins signs every pushed digest with the key in Vault Transit and attaches a signed SBOM ("Sign & attest SBOM"
stage; `sbom.spdx.json` is archived with the build). The cluster refuses anything else:

```bash
REF=$(kubectl --context tally -n tally get pod -l app=payments-api -o jsonpath='{.items[0].spec.containers[0].image}')
echo "$REF"                                                       # pinned to a digest by the admission policy
cosign verify --key cosign.pub --insecure-ignore-tlog --new-bundle-format=false "$REF" | head -c 300   # signed by the Vault key
cosign verify-attestation --key cosign.pub --insecure-ignore-tlog --type spdxjson "$REF" >/dev/null && echo "SBOM ok"

# An image that did not come through the pipeline:
kubectl --context tally -n tally run rogue --image=deepya123/tally:6281abc --restart=Never   # denied: not signed
kubectl --context tally -n tally run rogue --image=nginx --restart=Never                     # denied: not allowed here
```

The private key cannot be read, even by Jenkins (its policy allows `transit/sign` only):

```bash
kubectl --context tally -n vault exec vault-0 -- vault read transit/export/signing-key/tally-cosign   # error
```

Lab experiments run unsigned local builds (`tally:<sha>`), so they switch the policy to Audit first:
`ansible-playbook site.yml --tags policy -e image_policy=Audit` (and back without the `-e`).

## 7. Two-step payments (1 min)

```bash
API=<status page URL>
P=$(curl -s -XPOST $API/v1/payments -H 'Idempotency-Key: demo-hold-1' \
     -d '{"customer_id":"c-1","merchant_id":"m-1","amount_minor":10050,"capture":false}')
echo "$P"                                                   # status authorized, fee 0, authorized_until
ID=$(echo "$P" | python3 -c 'import json,sys; print(json.load(sys.stdin)["id"])')
curl -s -XPOST $API/v1/payments/$ID/capture -H 'Idempotency-Key: demo-cap-1' -d '{"amount_minor":6000}'
curl -s -XPOST $API/v1/payments/$ID/void -H 'Idempotency-Key: demo-void-1'   # 409: already captured
```

The capture posts the fee on Rs 60, credits the merchant, and returns the other Rs 40.50 to the customer in the same
journal entry. Invariant I8 (Kibana, "Invariants by app_version") checks that every settled hold left the clearing
account empty. The seeded fault `capture_drops_dust` keeps the paise of a partial capture in clearing. An
integration test catches it (it captures Rs 100 of a Rs 100.50 hold); deployed anyway, the canary gate rolls it back
on I8.

## 8. Results (1 min)

Show the tables in the README (`results/*.csv`), especially the seeded-bug benchmark: which layer catches which kind
of bug, and that clean releases are not rolled back. To regenerate a table: `python3 scripts/results_table.py`.
