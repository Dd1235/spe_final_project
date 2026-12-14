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

- **A seeded-bug benchmark for the pipeline itself.** Eleven realistic bugs live behind Go build tags.
  For each one the benchmark records which layer catches it (static checks, unit and property tests,
  integration tests, or the canary gate), how quickly, and how many payments the bad release wrote first.
  Clean releases go through the same gate to measure false rollbacks.
- **Repairing what a bad release wrote.** After a rollback, `remediate` finds the payments the bad SHA got
  wrong and posts compensating journal entries (dry run first, then a reviewed apply), the
  revert-and-repair approach Stripe describes for its ledger. Nothing in the ledger is ever edited.
- **A seeded nemesis.** Pods, Kafka and PostgreSQL are SIGKILLed on a reproducible schedule under load.
  Clients whose requests are cut mid-flight cannot know whether they were charged, so they retry with the
  same key; the audit shows how many of those had in fact committed and that none was charged twice.

| Rubric item | Marks | Where |
|---|---|---|
| Working project | 20 | Push → webhook → Jenkins → scans and tests → Docker Hub → Ansible → Kubernetes; refresh shows the change; logs in Kibana |
| Advanced features | 3 | **Vault** (dynamic Postgres credentials through the Agent Injector, AppRole for Jenkins), **Ansible roles** (7), **HPA** |
| Innovation | 2 | Invariant-gated canary with automatic rollback; zero downtime and correctness backed by measured counts |
| Domain | 5 | **Finance** (idempotent payments, double-entry ledger, reconciliation) and **DevSecOps** (gosec, govulncheck, gitleaks, Trivy, Vault, least-privilege DB roles, non-root read-only containers) |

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

I1–I4 are attributed to the `app_version` (git SHA) of the pod that wrote the rows, which is how a
canary's mistakes are told apart from the stable release's. I5–I7 are global. Corrections posted by
`remediate` are journal entries of their own kind, so a repaired payment satisfies I2–I4 and I6 again.

## CI/CD pipeline

`jenkins/Jenkinsfile`, triggered by the GitHub webhook:

1. **Checkout** (image tag = short SHA)
2. **Static checks and security scans**, in parallel: `gofmt`, `go vet`, `gosec`, `govulncheck`, `gitleaks`
3. **Unit and property tests** with `-race` (`pgregory.net/rapid`: random charge sequences always balance, fee + merchant share = amount, rounding matches exact arithmetic)
4. **Integration tests** against a throwaway PostgreSQL container: idempotency under 50 concurrent duplicates, key reuse, declines, the balance trigger, the HTTP API, every invariant firing on a tampered database, and outbox → Kafka (in-memory `kfake`) → projector → reconciler end to end
5. **Build** the image, **Trivy** scan (fails on fixable CRITICAL)
6. **Push** to Docker Hub, with credentials read from Vault through an AppRole (falls back to a Jenkins credential)
7. **Deploy canary** with Ansible: migrations Job, then one canary pod beside the stable pods (≈1/3 of traffic)
8. **Canary analysis** (`scripts/canary_gate.py`): polls Elasticsearch every 15 s for 3 minutes. It fails at once on any
   invariant violation for the canary's SHA, and on no traffic. It also compares the canary with the stable pods over
   the same window and the same traffic, in the spirit of Netflix's Kayenta: a 5xx rate more than 1 point higher, or a
   p99 latency above max(2 × stable, stable + 15 ms), fails it. Comparing against a live baseline rather than a fixed
   threshold means a busy node or a slow database moves both sides together instead of failing a good release.
9. **Promote** (rolling update of stable and the workers, canary to 0) or **roll back** (canary to 0, build red, and a
   `remediate` dry run archived with the build). Either way a deploy event is sent to Logstash and appears in Kibana

The two bugs on the `demo/*` branches pass every scan and test, and are caught only at step 8:

- `demo/fee-rounding-bug`: a new large-ticket pricing path uses a `float32` rate. Entries still balance,
  but some fees are 1 paisa off → **I3**.
- `demo/idempotency-bypass`: idempotency keys are namespaced per API instance. The tests use a single
  instance and pass; in the cluster, a client retry that lands on a different pod charges twice → **I4**.

## Seeded-bug benchmark

`internal/faults` holds eleven bugs, each compiled in only with its build tag (`go build -tags fault_fee_float32`);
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
- **Ansible** (`ansible/`): roles `common`, `cluster`, `vault`, `elk`, `observability`, `datastores`, `app`. `site.yml`
  brings up everything; `deploy.yml` (`track=canary|stable|abort`) is what Jenkins runs. Manifests are Jinja templates
  in `deploy/k8s/`. Ansible's own secrets (Vault root token, Postgres admin password) are in `ansible/secrets/vault.yml`,
  encrypted with `ansible-vault`; the password file lives outside the repo (`~/.tally/vault_pass`).
- **Vault** (Helm chart, dev mode): Kubernetes auth with one role and policy per service account; the **database secrets
  engine** issues Postgres logins with a 1 h TTL, each a member of one least-privilege group role
  (`tally_api`, `tally_relay`, `tally_projector`, `tally_reconciler`, `tally_remediator`). The Agent Injector renders them to
  `/vault/secrets/db.json`; the app reads that file for every new connection and recycles connections every 10 minutes,
  so rotated credentials are picked up without restarts. Postgres itself gets its admin password from Vault KV.
  No password appears in any manifest, ConfigMap or Secret.

## Logging and the dashboard

Every service logs JSON (`log/slog`): `ts, level, msg, service, app_version, pod, request_id, payment_id,
idempotency_key_hash, route, status, latency_ms, retried`, plus service-specific fields. Filebeat (DaemonSet) ships
container logs of the `tally` namespace to Logstash on the host, which parses the JSON and writes
`tally-logs-YYYY.MM.dd` with an explicit index template. Kibana's **Tally ops** dashboard
(`elk/kibana/tally-dashboard.ndjson`, generated by `scripts/kibana_dashboard.py` and imported by Ansible) shows payments
and latency per version, HTTP status codes, idempotent replays, invariant violations by invariant and by version,
payments-api pods serving (HPA), outbox lag, load generator loss/duplicate counters and Jenkins deploy events.

## Results

RESULTS_PLACEHOLDER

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
web/templates/              status page
deploy/k8s/                 Jinja-templated manifests rendered by Ansible
ansible/                    site.yml, deploy.yml, loadgen.yml, remediate.yml, roles/, encrypted secrets
elk/                        docker-compose, Logstash pipeline, index template, Kibana dashboard
jenkins/Jenkinsfile
scripts/                    canary gate, deploy events, Vault helpers, Kibana generator, experiments/
results/                    experiment CSVs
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
