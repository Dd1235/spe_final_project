# Tally: zero-downtime payments ledger with invariant-gated deployments

CSE 816 (Software Production Engineering) final project.

Tally is a small payments platform in Go. It takes card-style charges with idempotency keys, writes
balanced double-entry ledger records to PostgreSQL, and publishes events to Kafka through a
transactional outbox. Around it sits a complete DevOps pipeline (GitHub, Jenkins, Docker, Ansible,
Kubernetes, ELK, Vault). Its distinguishing feature: **a release is promoted only if the ledger stays
correct.** A reconciler checks business invariants every 10 seconds and logs the results per release.
After a canary rollout, Jenkins reads those results from Elasticsearch and rolls the release back
automatically if it broke an invariant, even when every health check is green. "Zero downtime" is
measured: a load generator runs through every deploy and pod kill, and audits every accepted payment
afterwards for losses and duplicates.

Three things go beyond a typical pipeline:

- **A seeded-bug benchmark for the pipeline itself.** Twelve realistic bugs live behind Go build tags.
  For each one the benchmark records which layer catches it (static checks, unit and property tests,
  integration tests, or the canary gate), how quickly, and how many payments the bad release wrote first.
  Clean releases go through the same gate to measure false rollbacks.
- **Repairing what a bad release wrote.** After a rollback, `remediate` finds the payments the bad SHA got
  wrong and posts compensating journal entries (dry run first, then a reviewed apply), the
  revert-and-repair approach Stripe describes for its ledger. Nothing in the ledger is ever edited.
- **A seeded nemesis.** Pods, Kafka and PostgreSQL are SIGKILLed on a reproducible schedule under load.
  Clients whose requests are cut mid-flight cannot know whether they were charged, so they retry with the
  same key; the audit shows how many of those had in fact committed and that none was charged twice.

Two more pieces round it out:

- **Two-step payments.** Authorize now, capture later (in full or in part), void, or let the hold expire, as with
  card payments. Held money sits in a real `clearing:holds` ledger account, so a new invariant (I8) can prove that
  every settled hold left clearing empty. A seeded bug that keeps a partial capture's last paise in clearing
  is caught by an integration test, and by the canary on I8 when that test is taken away.
- **Signed images only.** Jenkins signs each pushed digest with a key that never leaves Vault (Transit engine) and
  attaches a signed SBOM; Kyverno and a built-in ValidatingAdmissionPolicy refuse unsigned or unknown images.

| Rubric item | Marks | Where |
|---|---|---|
| Working project | 20 | Push → webhook → Jenkins → scans and tests → Docker Hub → Ansible → Kubernetes; refresh shows the change; logs in Kibana |
| Advanced features | 3 | **Vault** (dynamic Postgres credentials through the Agent Injector, AppRole for Jenkins, Transit signing key), **Ansible roles** (8), **HPA** |
| Innovation | 2 | Invariant-gated canary with automatic rollback; zero downtime and correctness backed by measured counts |
| Domain | 5 | **Finance** (idempotent payments, authorize/capture, double-entry ledger, reconciliation) and **DevSecOps** (gosec, govulncheck, gitleaks, Trivy, image signing with a Vault-held key, SBOM attestation, admission control, Vault, least-privilege DB roles, non-root read-only containers) |

Mandatory functionality from the guidelines:

- [x] An incremental `git push` triggers Jenkins via the GitHub webhook (*GitHub hook trigger for GITScm polling*)
- [x] Jenkins fetches and builds the code
- [x] Automated tests run (unit, property-based, PostgreSQL integration, end-to-end outbox→Kafka→projector)
- [x] Docker images are pushed to Docker Hub (`deepya123/tally:<git-sha>`)
- [x] Images are deployed to Kubernetes with Ansible
- [x] Refreshing the app shows the new change without downtime (rolling update, measured below)
- [x] Application logs go to ELK; the Kibana dashboard *Tally ops* visualises them

---

## Architecture

```
                 ┌──────────────────────── Kubernetes (minikube profile "tally") ─────────────────────┐
 loadgen ─HTTP─▶ │ Service payments-api ─┬─▶ Deployment payments-api        (stable, HPA 2-5 pods)    │
 browser ──────▶ │   (NodePort 30080)    └─▶ Deployment payments-api-canary (0-1 pod)                 │
                 │        │ one DB transaction: payment + journal entry + 3 postings + outbox row     │
                 │        ▼                                                                           │
                 │   PostgreSQL ◀── outbox-relay ──▶ Kafka (KRaft) topic payments.events              │
                 │        ▲                                │                                          │
                 │        │                                ▼                                          │
                 │   reconciler (every 10 s)        balance-projector (dedupes by event_id)           │
                 │                                                                                    │
                 │   Vault + Agent Injector ── short-lived DB credentials ──▶ every pod               │
                 │   Filebeat DaemonSet ── container logs ───────────────────────────────────────────┼─▶ Logstash ─▶ Elasticsearch ─▶ Kibana
                 └────────────────────────────────────────────────────────────────────────────────────┘     (Docker Compose on the host)
 GitHub ─webhook (ngrok)─▶ Jenkins (host) ──▶ Docker Hub
                              ├─▶ ansible-playbook deploy.yml ──▶ cluster
                              └─▶ canary gate: query Elasticsearch ──▶ promote | roll back
```

### Services (one Go module, one image, `cmd/<name>`)

| Service | Responsibility |
|---|---|
| `payments-api` | `POST /v1/payments` (requires `Idempotency-Key`), `GET /v1/payments/{id}`, `POST /v1/audit/keys`, status page `/`, `/healthz`, `/readyz`. Writes the payment, journal entry, postings and outbox row in **one transaction**. |
| `outbox-relay` | Claims unpublished outbox rows with `FOR UPDATE SKIP LOCKED`, publishes them to Kafka (acks=all, idempotent producer), marks them published. At-least-once. |
| `balance-projector` | Consumes `payments.events`, updates `merchant_balances`. The dedupe insert and the balance update share a transaction, and offsets are committed after it, so every event is applied exactly once. |
| `reconciler` | Checks invariants I1–I7 in one repeatable-read snapshot every 10 s and logs one JSON line per invariant per `app_version`. |
| `loadgen` | Constant-rate (or ramped) charges; ~10% are submitted again with the same key to simulate client retries. At the end it audits every accepted key through the API and reports lost, duplicated and failed payments plus latency percentiles. |
| `migrate` | Applies the embedded SQL migrations; runs as a Kubernetes Job before each rollout. |
| `remediate` | Blast-radius report (dry run) and compensating entries for a rolled-back release; runs as a Kubernetes Job with its own least-privilege DB role. |

All binaries ship in one image (`FROM scratch`, static, uid 65532, read-only root filesystem, all
capabilities dropped), so a build has one tag, one Trivy scan and one push, and every service is tied
to the same git SHA.

### Money and the ledger

- Amounts are `int64` paise. No floats touch money.
- Fee: `fee = (amount*290 + 5000)/10000 + 30` (2.9% rounded half-up plus 30 paise), in `internal/fees`.
  The API and the reconciler call the same function.
- A charge produces one journal entry with three postings: debit `customer:C`, credit `merchant:M`
  `amount - fee`, credit `platform:fees` `fee`. A deferred constraint trigger refuses to commit any entry
  that does not sum to zero.
- Idempotency: `INSERT … ON CONFLICT (idempotency_key) DO NOTHING`. On a conflict, the stored request hash
  is compared: same body → the stored payment is returned (200, `Idempotent-Replayed: true`); different body → 422.
  Fifty concurrent submissions of one key produce exactly one payment (tested).
- Two-step payments: `"capture": false` posts customer −amount, `clearing:holds` +amount (no fee yet).
  `POST /v1/payments/{id}/capture` (optional `amount_minor` ≤ authorized) posts one entry: clearing −authorized,
  merchant +(captured − fee), fees +fee, customer +(authorized − captured). `/void` and the expiry sweep
  (`AUTH_TTL`, every pod, `FOR UPDATE SKIP LOCKED`) post the release. Settlement locks the payment row, so a capture
  racing a void settles once, and a retried capture with the same Idempotency-Key returns the stored result (tested).

### Invariants (what the canary gate checks)

| ID | Invariant | Catches |
|---|---|---|
| I1 | Every journal entry sums to zero; the whole ledger sums to zero | Unbalanced writes |
| I2 | A succeeded payment has exactly one charge entry, a declined one none | Lost or duplicated ledger writes |
| I3 | The fee charged (stored fee plus any correction) equals `fees.Compute(amount_minor)` | Fee and rounding bugs that still balance |
| I4 | No two succeeded payments share merchant + client key + request body | Idempotency bypass (double charges) |
| I5 | No outbox row waits more than 60 s | Stuck relay |
| I6 | Each merchant balance equals the sum of its postings for the events the projector has processed | Projector double-applying or dropping events |
| I7 | Every payment older than 2 minutes has reached the projector | Events lost anywhere between API and balances |
| I8 | Every captured, voided or expired payment left `clearing:holds` at zero; clearing equals the open holds; no hold is overdue | Money stranded by settlement bugs |

I1–I4 and I8 are attributed to the `app_version` (git SHA) of the pod that wrote the rows, which is how a
canary's mistakes are told apart from the stable release's. I5–I7 are global. Corrections posted by
`remediate` are journal entries of their own kind, so a repaired payment satisfies I2–I4 and I6 again. For a
two-step payment the release that captured, voided or expired it is blamed (`settled_version`), not the one
that authorized it.

## CI/CD pipeline

`jenkins/Jenkinsfile`, triggered by the GitHub webhook:

1. **Checkout** (image tag = short SHA)
2. **Static checks and security scans**, in parallel: `gofmt`, `go vet`, `gosec`, `govulncheck`, `gitleaks`
3. **Unit and property tests** with `-race` (`pgregory.net/rapid`: random charge sequences always balance, fee + merchant share = amount, rounding matches exact arithmetic)
4. **Integration tests** against a throwaway PostgreSQL container: idempotency under 50 concurrent duplicates, key reuse, declines, the balance trigger, the HTTP API, every invariant firing on a tampered database, and outbox → Kafka (in-memory `kfake`) → projector → reconciler end to end
5. **Build** the image, **Trivy** scan (fails on fixable CRITICAL)
6. **Push** to Docker Hub, with credentials read from Vault through an AppRole (falls back to a Jenkins credential)
7. **Sign & attest SBOM** (`scripts/sign_image.sh`): cosign signs the pushed digest with `hashivault://tally-cosign`
   (Vault Transit; Jenkins may sign but cannot read the key), syft writes an SPDX SBOM, cosign attests it, and both
   are verified against `cosign.pub`. `sbom.spdx.json` is archived with the build
8. **Deploy canary**: a preflight (`scripts/preflight.sh`) first checks that the reconciler has reported in the last
   minute and that no service is being refused by PostgreSQL, so a broken environment stops the pipeline with its real
   cause; then, with Ansible, the migrations Job, one canary pod beside the stable pods (≈1/3 of traffic) and a fresh
   15-minute load generator
9. **Canary analysis** (`scripts/canary_gate.py`): polls Elasticsearch every 15 s for 3 minutes. It fails at once on any
   invariant violation for the canary's SHA, and on no traffic. It also compares the canary with the stable pods over
   the same window and the same traffic, in the spirit of Netflix's Kayenta: a 5xx rate more than 1 point higher fails
   it, and so does a p99 above max(2 × stable, stable + 15 ms) in at least half of the 10-second buckets where both
   sides served traffic. Comparing against a live baseline rather than a fixed threshold means a busy node or a slow
   database moves both sides together; comparing bucket by bucket stops a spike that happens to fall on more of the
   canary's requests from failing a good release (pipeline build #2 was rolled back that way before the change). The
   gate fails closed: anything but an explicit promote verdict rolls back.
10. **Promote** (rolling update of stable and the workers, canary to 0) or **roll back** (canary to 0, build red, and a
   `remediate` dry run archived with the build). Either way a deploy event is sent to Logstash and appears in Kibana

The two bugs on the `demo/*` branches pass every scan and test, and are caught only at step 9. The first was also
pushed to `main` through the webhook: build #7 was rolled back on I3 33 s into its canary, the fees were repaired,
and the revert was promoted in build #10 (see "Pipeline runs" under Results).

- `demo/fee-rounding-bug`: a new large-ticket pricing path uses a `float32` rate. Entries still balance,
  but some fees are 1 paisa off → **I3**.
- `demo/idempotency-bypass`: idempotency keys are namespaced per API instance. The tests use a single
  instance and pass; in the cluster, a client retry that lands on a different pod charges twice → **I4**.

## Seeded-bug benchmark

`internal/faults` holds twelve bugs, each compiled in only with its build tag (`go build -tags fault_fee_float32`);
in a normal build every faulty branch is dead code. Each is written the way a reasonable engineer might have written
the feature:

| Fault | The plausible story |
|---|---|
| `fee_float32` | Large-ticket pricing keeps its rate in a `float32` "config" value |
| `idem_per_instance` | Idempotency keys namespaced per API pod "to reduce index contention" |
| `n_plus_one` | A merchant velocity check queries each of the last 30 minutes separately |
| `aml_missing_table` | A new AML screen for approved charges over Rs 4,000 reads a table whose migration did not ship |
| `outbox_after_commit` | The outbox row is written after the commit "to keep the main transaction short" |
| `fee_truncate` | Fee rounding changed from half-up to truncation |
| `projector_no_dedupe` | The projector adds to the balance even for an event it has already processed |
| `sign_flip` | The merchant posting is written with the wrong sign |
| `key_reuse_unchecked` | The replay path skips the request-hash comparison |
| `decline_posts_ledger` | Declined charges still write a journal entry |
| `replay_reposts_entry` | Replays re-post the journal entry to "self-heal" missing ones |

`scripts/experiments/e6_fault_matrix_tests.sh` runs the pipeline's pre-deploy layers against each fault in order and
records the first one that fails. `e6_fault_matrix_canary.sh` then deploys every fault that got through as a canary,
three times each under load, along with clean releases, and records the gate's verdict. Each canary run gets its own
image tag, hence its own `app_version`, so no run can see another's evidence. The results are in [Results](#results).

The faults were chosen to span the layers, so the split between layers says more about the faults than about the
tests. What the benchmark does show is that each layer catches what it is built to catch, that the gate catches the
classes that tests structurally cannot (behaviour across several pods, latency, a schema that differs from the test
database), and how many payments a bad release writes before the gate stops it.

## Repairing a bad release

A rollback stops the damage but does not undo it. `cmd/remediate` does that, in two steps:

```bash
cd ansible
ansible-playbook remediate.yml -e bad_version=<sha>             # dry run: blast radius, nothing written
ansible-playbook remediate.yml -e bad_version=<sha> -e remediate_apply=true \
    -e remediate_reason="INC-42, approved by <name>"            # post the corrections
```

- It always runs the **stable** image (the fixed code), never the bad one.
- **Wrong fees** get a fee adjustment: an entry moving the difference between the merchant and `platform:fees`.
  **Duplicate charges** (several succeeded payments for one merchant, client key and request body, at least one written
  by the bad release) keep the earliest and fully reverse the rest, refunding the customer.
- The ledger is append-only. Every correction is a new journal entry of kind `correction`, recorded in `corrections`
  with the reason, and published through the outbox as `payment.corrected`, so the projected merchant balances follow.
- `corrections` has `UNIQUE (payment_id, kind)`, so applying the same plan twice corrects nothing twice (tested).
- The remediator logs in through Vault as its own group role, `tally_remediator`, which can insert ledger rows but
  cannot update or delete anything.

These are the two kinds of damage the benchmark showed can reach production data. The other faults are stopped before
deploy, or (latency, 5xx) write nothing wrong.

## Kubernetes, Ansible and Vault

- **Online migrations:** `migrations/0003` and `0004` show the pattern. A column with a constant default is a catalog
  change, not a rewrite; a `CHECK` is added `NOT VALID` and validated separately under a lock that lets writes continue;
  the index is built `CONCURRENTLY`; `lock_timeout` makes the migration give up rather than queue every write behind
  it. Files whose first line is `-- tally:no-transaction` run statement by statement outside a transaction, which
  `CREATE INDEX CONCURRENTLY` requires.
- **Zero-downtime rollout:** `maxUnavailable: 0`, `maxSurge: 1`, readiness on `/readyz` (DB ping, fails while draining),
  `preStop` sleep 5 s, `http.Server.Shutdown` on SIGTERM, `terminationGracePeriodSeconds: 30`, PDB `minAvailable: 1`.
- **HPA:** `ContainerResource` CPU 60% on the app container (the Vault sidecar does not dilute it), 2–5 replicas.
- **Admission control** (role `policy`): a Kyverno `ImageValidatingPolicy` admits `deepya123/tally` images only with a
  signature and an SPDX SBOM attestation from the Vault Transit key, and rewrites the tag to the verified digest; a
  built-in `ValidatingAdmissionPolicy` (CEL, no webhook) allows nothing else in the namespace but the platform images.
  `-e image_policy=Audit` relaxes both for lab runs of unsigned local builds.
- **Ansible** (`ansible/`): roles `common`, `cluster`, `vault`, `elk`, `observability`, `datastores`, `policy`, `app`. `site.yml`
  brings up everything; `deploy.yml` (`track=canary|stable|abort`) is what Jenkins runs. Manifests are Jinja templates
  in `deploy/k8s/`. Ansible's own secrets (Vault root token, Postgres admin password) are in `ansible/secrets/vault.yml`,
  encrypted with `ansible-vault`; the password file lives outside the repo (`~/.tally/vault_pass`).
- **Vault** (Helm chart, dev mode): Kubernetes auth with one role and policy per service account; the **database secrets
  engine** issues Postgres logins with a 1 h TTL, each a member of one least-privilege group role
  (`tally_api`, `tally_relay`, `tally_projector`, `tally_reconciler`, `tally_remediator`). The Agent Injector renders them to
  `/vault/secrets/db.json`; the app reads that file for every new connection and recycles connections every 10 minutes,
  so rotated credentials are picked up without restarts. Postgres itself gets its admin password from Vault KV.
  No password appears in any manifest, ConfigMap or Secret.

## Operator console

`scripts/console.sh` starts a small web console on http://127.0.0.1:8099 (`tools/console`: Go, one embedded page,
no dependencies beyond the module). It shows the whole system on one page and runs the usual demonstrations without a
terminal:

- **Payments & ledger**: send a charge or an authorization with an Idempotency-Key, retry it (200, replayed), reuse
  the key with a different body (422), capture part of a hold or void it, and open any payment's journal entries and
  postings (with their zero sum) and its event trail: outbox row → published to Kafka → applied by the projector.
- **Releases & gate**: Jenkins runs with every stage, a "run the pipeline" button, deploy events and repairs, and the
  numbers the gate compares: traffic, 5xx and p50/p99 per release and track, and invariants I1–I8 per release.
- **Cluster & load**: workloads (digest-pinned images), the HPA's CPU and replicas, pods with a Kill button, and the
  load generator (start, stop, live accepted/lost/duplicated).
- **Vault & signing**: each service's current Vault-issued PostgreSQL role and its expiry, `cosign verify` of the
  running digest, and admission dry runs (the signed image is admitted; an unsigned push, a foreign image and an
  attempt to export the signing key are refused).

It runs on the operator's machine, not in the cluster: it calls kubectl, cosign and Ansible with fixed arguments and
validated input, reads Elasticsearch and Jenkins, and reaches the API through its own `kubectl port-forward`. It
listens on 127.0.0.1 and refuses requests whose Host or Origin is not local, so another web page cannot drive it.

## Logging and the dashboard

Every service logs JSON (`log/slog`): `ts, level, msg, service, app_version, pod, request_id, payment_id,
idempotency_key_hash, route, status, latency_ms, retried`, plus service-specific fields. Filebeat (DaemonSet) ships
container logs of the `tally` namespace to Logstash on the host, which parses the JSON and writes
`tally-logs-YYYY.MM.dd` with an explicit index template. Kibana's **Tally ops** dashboard
(`elk/kibana/tally-dashboard.ndjson`, generated by `scripts/kibana_dashboard.py` and imported by Ansible) shows payments
and latency per version, HTTP status codes, idempotent replays, invariant violations by invariant and by version,
payments-api pods serving (HPA), outbox lag, load generator loss/duplicate counters and Jenkins deploy events.

## Results

Measured on one laptop (Apple M-series; minikube with 4 CPUs and 6 GB; PostgreSQL 16; one Kafka broker) with
synthetic load, image `6a843dc` unless a table says otherwise. In E6, the clean releases, `n_plus_one` and
`capture_drops_dust` were re-run on base `ac2ed84` after the gate began comparing latency per 10 s bucket; those runs
replace the earlier ones. The numbers show that each mechanism works and what
happens without it; they are not capacity figures. Raw rows are in `results/*.csv`; this section is generated by
`python3 scripts/results_table.py` from the scripts in `scripts/experiments/`.

**Pipeline runs: every Jenkins build of the `tally` job**

| Build | Trigger | Commit | Outcome | Gate's reason | Minutes | What it showed |
|---|---|---|---|---|---|---|
| #1 | manual | `6281abc` | promoted |  | 6 | promoted without analysis: the gate's error was hidden by a pipe, so the gate now fails closed |
| #2 | manual | `507bc30` | rolled back by the gate | p99 latency 31.5 ms vs stable 11.9 ms | 4 | a good release; one host stall skewed a whole-window p99, so latency is now compared per 10 s bucket |
| #3 | manual | `510359c` | failed in Deploy canary |  | 5 | the new admission policy stalled the load generator Job's deletion; fixed with matchConditions and autogen off |
| #4 | manual | `2edd6e4` | failed in Deploy canary |  | 9 | Kyverno could not find the SBOM attestation on Docker Hub; attestations now go through OCI referrers |
| #5 | GitHub push | `1591e98` | failed in Sign & attest SBOM |  | 20 | the pipeline's own verify needed the classic signature format flag |
| #6 | GitHub push | `ab9ca52` | promoted |  | 56 | release 2 (authorize/capture) promoted; signed image now on every pod (56 min: the laptop slept during the canary) |
| #7 | GitHub push | `b0fc16f` | rolled back by the gate | invariant violations: I3=7 | 3 | the large-ticket fee bug: rolled back on I3, then repaired with 16 fee adjustments |
| #8 | GitHub push | `5df7bca` | rolled back by the gate | no reconciler results for this version | 5 | the laptop had slept past the database lease; the gate had no evidence and failed closed |
| #9 | GitHub push | `0a29da4` | rolled back by the gate | no reconciler results for this version | 6 | same cause; a preflight now stops the pipeline before the canary with the real reason |
| #10 | GitHub push | `eeefb91` | promoted |  | 6 | the revert, promoted with 0 violations |

**E1: rolling deploys under load**

| Condition | Deploys | Rate (req/s) | Charges | Lost | Duplicated | Failed charges | 5xx | Connection errors | p99 (ms) |
|---|---|---|---|---|---|---|---|---|---|
| preStop + graceful drain | 20 | 100 | 85001 | 0 | 0 | 0 | 0 | 0 | 8.03 |
| ablation: no preStop, no drain | 10 | 100 | 45001 | 0 | 0 | 0 | 0 | 11 | 8.52 |

**E2: seeded nemesis, one pod (API, relay, projector, reconciler, Kafka or PostgreSQL) SIGKILLed every 30 s**

| Condition | Seed | Minutes | Pods killed | Charges | Unknown outcomes | ...of which had committed | Lost | Duplicated | Events never projected | Max outbox lag (ms) |
|---|---|---|---|---|---|---|---|---|---|---|
| transactional outbox | 1 | 10 | 20 | 55282 | 486 | 0 | 0 | 0 | 0 | 120610 |
| ablation: publish to Kafka after commit | 1 | 10 | 20 | 55278 | 2366 | 1876 | 0 | 0 | 1863 | 0 |

**E3: the demo bugs without the gate** (health-check-only pipeline, bug promoted to 100% of traffic; the same bugs through the gate are `fee_float32` and `idem_per_instance` in E6 and E7)

| Bug | Minutes at 100% | Rate (req/s) | Payments written by the bug | Bad payments |
|---|---|---|---|---|
| fee-rounding | 2 | 60 | 9326 | 297 |
| idempotency-bypass | 2 | 60 | 8745 | 159 |

**E6: seeded-bug benchmark, which layer catches each fault**

| Fault | Caught before deploy by | Canary verdicts | Detection after canary ready (s), median | Payments the canary wrote before rollback (median) | Gate's reason |
|---|---|---|---|---|---|
| `aml_missing_table` | none | 3/3 rolled back | 15 | 313 | 5xx rate 16.77% vs stable 0.00%; 5xx rate 18.97% vs stable 0.00%; 5xx rate 20.48% vs stable 0.00% |
| `fee_float32` | none | 3/3 rolled back | 10 | 487 | invariant violations: I3=18; invariant violations: I3=6 |
| `idem_per_instance` | none | 3/3 rolled back | 15 | 373 | invariant violations: I4=10; invariant violations: I4=11; invariant violations: I4=6 |
| `n_plus_one` | none | 2/2 rolled back | 63 | 1374 | p99 latency above stable in 3 of 4 10s buckets (worst 65.8 m; p99 latency above stable in 3 of 5 10s buckets (worst 66.9 m |
| `outbox_after_commit` | none | 0/3 rolled back | | | promoted (missed) |
| `capture_drops_dust` | integration tests (`TestHoldLeftInClearingIsCaughtAndReleased`); deployed anyway as an ablation | 3/3 rolled back | 10 | 260 | invariant violations: I8=1; invariant violations: I8=2; invariant violations: I8=3 |
| `decline_posts_ledger` | integration tests (`TestDeclinedChargeHasNoLedgerEntry`, `TestOutboxToProjectorEndToEnd`) | not deployed | | | |
| `key_reuse_unchecked` | integration tests (`TestKeyReuseWithDifferentBodyIsRejected`, `TestPaymentsAPI`) | not deployed | | | |
| `projector_no_dedupe` | integration tests (`TestOutboxToProjectorEndToEnd`) | not deployed | | | |
| `replay_reposts_entry` | integration tests (`TestConcurrentDuplicatesResolveToOneWinner`) | not deployed | | | |
| `sign_flip` | integration tests (`TestChargeWritesBalancedEntryAndOutboxRow`, `TestConcurrentDuplicatesResolveToOneWinner` +4 more) | not deployed | | | |
| `fee_truncate` | unit / property tests (`TestComputeKnownValues`, `TestPropertyMatchesExactRounding`) | not deployed | | | |

Clean releases through the same gate: **0 of 8 rolled back** (false positives).

**E7: the incident loop: canary, rollback, blast radius, repair**

| Fault | Gate verdict | Detected after (s) | Payments by the bad release | Fee adjustments | Duplicates reversed | Customer refunds (Rs) | Net merchant change (Rs) | Plan (s) | Apply (s) | Violations before → after | Reconciler clean after (s) | Re-plan finds |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| `fee_float32` | rollback | 25.2 | 531 | 11 | 0 | 0.00 | -0.11 | 7.1 | 6.9 | 10 → 0 | 25 | 0 |
| `idem_per_instance` | rollback | 20.2 | 579 | 0 | 27 | 39,103.74 | -37,961.62 | 7.1 | 6.9 | 19 → 0 | 15 | 0 |

**E8: online schema migration under load**

| Live payments rows | Load (req/s) | Migrations | SQL time (ms) | Charges during deploy | Failed | Lost | 5xx | p99 (ms) |
|---|---|---|---|---|---|---|---|---|
| 386,354 | 100 | 0003_corrections, 0004_online_indexes | 205 | 15001 | 0 | 0 | 0 | 5.96 |

**E4: load ramp and the HPA** (API container CPU limit lowered for the run so the API pods, not PostgreSQL, saturate first on one laptop; the first pair is the earlier run at the normal limit, where two pods never saturated)

| Condition | API CPU limit | Ramp | First scale-out (s) | Max replicas | Charges | Failed | Lost | p50 (ms) | p99 (ms) |
|---|---|---|---|---|---|---|---|---|---|
| HPA (CPU 60%, 2-5) | 500m | 50→400 req/s over 4m | 285 | 3 | 101997 | 0 | 0 | 0.79 | 14.25 |
| ablation: fixed 2 replicas | 500m | 50→400 req/s over 4m | none | 2 | 101998 | 0 | 0 | 0.79 | 10.8 |
| HPA (CPU 60%, 2-5) | 100m | 50→600 req/s over 4m | 220 | 4 | 149998 | 0 | 0 | 0.95 | 125.86 |
| ablation: fixed 2 replicas | 100m | 50→600 req/s over 4m | none | 2 | 149998 | 0 | 0 | 1.46 | 842.4 |

**E5: client retries with the same idempotency key**

| Condition | Retry share | Charges | Replays answered from the ledger | Duplicate payments |
|---|---|---|---|---|
| idempotency on | 10% | 4500 | 443 | 0 |
| idempotency on | 30% | 4501 | 1316 | 0 |
| ablation: idempotency off | 10% | 4500 | 0 | 442 |
| ablation: idempotency off | 30% | 4500 | 0 | 1318 |

## Running it

Requirements: macOS or Linux with Docker (Colima or Docker Desktop, ≥ 10 GB RAM and ≥ 40 GB disk for the VM), Go,
kubectl, helm, minikube, Ansible with `kubernetes.core`, and for the pipeline Jenkins, trivy, gosec, govulncheck,
gitleaks. On macOS, `ansible-playbook site.yml --tags common` installs the Homebrew ones.

**Local, no Kubernetes** (Postgres, Kafka, all services):

```bash
docker compose up -d --build                     # status page on http://localhost:8088
docker compose run --rm loadgen -rate 100 -duration 1m
```

**Tests:**

```bash
go test -race ./...                              # unit + property tests (integration tests skip)
docker run -d --name tally-test-pg -e POSTGRES_PASSWORD=test -p 55432:5432 postgres:16-alpine
TALLY_TEST_DATABASE_URL='postgres://postgres:test@localhost:55432/postgres?sslmode=disable' go test -race ./...
```

**Full environment:**

```bash
scripts/bootstrap_secrets.sh                     # ~/.tally/vault_pass + encrypted ansible/secrets/vault.yml
cd ansible
ansible-playbook site.yml -e image_tag=<sha>     # cluster, Vault, ELK, Filebeat, Postgres, Kafka, app
ansible-playbook loadgen.yml -e loadgen_rate=50 -e loadgen_duration=10m
minikube -p tally service payments-api -n tally --url    # status page
open http://localhost:5601/app/dashboards#/view/tally-ops
```

To deploy a locally built image without Docker Hub: `docker build -t tally:x . && minikube -p tally image load tally:x`,
then pass `-e image_repo=tally -e image_tag=x`.

Jenkins setup and the webhook: [docs/JENKINS.md](docs/JENKINS.md). Evaluation walkthrough: [docs/DEMO.md](docs/DEMO.md).

## Repository layout

```
cmd/{payments-api,outbox-relay,balance-projector,reconciler,loadgen,migrate,remediate}/
internal/{fees,ledger,idempotency,payments,outbox,projector,reconciler,remediation,faults,httpapi,events,store,loadgen,...}/
migrations/                 SQL schema and least-privilege roles (embedded in the binaries)
tools/console/              operator console for demos (runs on the laptop; not in the image)
web/templates/              status page
deploy/k8s/                 Jinja-templated manifests rendered by Ansible
ansible/                    site.yml, deploy.yml, loadgen.yml, remediate.yml, roles/, encrypted secrets
elk/                        docker-compose, Logstash pipeline, index template, Kibana dashboard
jenkins/Jenkinsfile
scripts/                    canary gate, deploy events, Vault helpers, Kibana generator, experiments/
results/                    experiment CSVs and the Jenkins build history
Dockerfile, docker-compose.yml
```

## Design notes and deviations from the spec

Every design choice, what it was chosen over, why, and what it costs, plus what happens when each component dies
mid-flight: [docs/DECISIONS.md](docs/DECISIONS.md).

- **One image instead of one per service.** Every Deployment runs the same image with a different command. Faster
  builds and scans, and per-SHA attribution is exact.
- **`FROM scratch` instead of distroless.** Same contents (static binaries, CA bundle, a passwd entry); it also avoids
  pulling from gcr.io, which hung inside the Colima VM.
- **Integration tests use a plain Postgres container** started by the pipeline instead of testcontainers-go. Fewer
  moving parts with Colima, same coverage.
- **I7** was added to the spec's I1–I6: I6 only compares events the projector has seen, so lost events need their own check.
- **The fee bug uses `float32`.** A `float64` with `math.Round` version, as the spec suggested, turned out to give the
  correct fee for every amount from Rs 1 to Rs 5,000 (checked exhaustively), so it would not have been a bug at all.
- **Migrations must be backward compatible** (expand, then contract in a later release), because the stable pods keep
  serving while the canary runs against the migrated schema.
- Vault runs in **dev mode** (in memory) for the demo; `site.yml` re-creates its configuration after a restart.

## Prior art

The design follows published practice; these are the sources worth reading alongside the code.

- Stripe, [Ledger: Stripe's system for tracking and validating money movement](https://stripe.dev/blog/ledger-stripe-system-for-tracking-and-validating-money-movement):
  an immutable double-entry ledger checked by data-quality invariants, and repair by compensating entries.
- Stripe, [Designing robust and predictable APIs with idempotency](https://stripe.com/blog/idempotency), and Brandur Leach,
  [Implementing Stripe-like idempotency keys in Postgres](https://brandur.org/idempotency-keys): keys, request
  fingerprints, retries after unknown outcomes.
- Brandur Leach, [Transactionally staged job drains in Postgres](https://brandur.org/job-drain), and
  [microservices.io: Transactional outbox](https://microservices.io/patterns/data/transactional-outbox.html).
- Stripe, [Canonical log lines](https://stripe.com/blog/canonical-log-lines): one structured line per request,
  which is what makes per-SHA attribution in Elasticsearch possible.
- Stripe, [Online migrations at scale](https://stripe.com/blog/online-migrations), and the PostgreSQL documentation
  on `ALTER TABLE … NOT VALID` and `CREATE INDEX CONCURRENTLY`.
- Square, [Books: an immutable double-entry accounting database service](https://developer.squareup.com/blog/books-an-immutable-double-entry-accounting-database-service/).
- Airbnb, [Avoiding double payments in a distributed payments system](https://medium.com/airbnb-engineering/avoiding-double-payments-in-a-distributed-payments-system-2981f6b070bb).
- Netflix and Google, [Kayenta / Spinnaker canary analysis](https://spinnaker.io/docs/guides/user/canary/): judging a
  canary against a baseline that receives the same traffic.
- Kyle Kingsbury, the [Jepsen](https://jepsen.io/analyses) analyses, and TigerBeetle's
  [VOPR](https://docs.tigerbeetle.com/about/vopr): fault injection with a checker that judges the history afterwards,
  and seeds that make a failing schedule reproducible. Tally's nemesis is a much lighter version of the same idea.
