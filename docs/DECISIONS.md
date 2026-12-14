# Design decisions

Each choice in Tally, what it was chosen over, why, and what it costs. The cost column matters as much as the
reason: it is what you give up, and what would change the decision.

| Area | Picked | Instead of | Why | What it costs |
|---|---|---|---|---|
| Money type | int64 minor units (paise) | float64, or a decimal type | Exact and fast; every product fits in int64 up to the Rs 1 crore cap. The fee bug demo shows what a float32 rate does. | You convert at the edges and must cap amounts so products cannot overflow. |
| Ledger | Double-entry postings plus a deferred trigger that rejects unbalanced entries | A balance column updated in place | Every rupee has a source and a destination, history is append-only, and an unbalanced write cannot commit, even from a buggy release. | Three inserts per charge, and balances must be derived or projected. |
| Idempotency | Unique index with INSERT … ON CONFLICT DO NOTHING, plus a request hash | Check-then-insert, or a Redis lock | The database already serialises on the index: no race window, no second system to keep consistent with the ledger. | The key table grows forever (fine here; production would expire keys after a retention window). |
| Key scope | Merchant-scoped keys (merchant + client key) | Global keys | Two merchants can use the same key without colliding, as Stripe scopes keys per account. | The scope has to be right; the idempotency-bypass demo is exactly a wrong scope. |
| Events | Transactional outbox, relayed to Kafka | Publish to Kafka after commit (dual write), or CDC with Debezium | The event commits with the payment or not at all. The ablation measured events lost without it under chaos. | A relay process, a little latency, and at-least-once delivery that consumers must handle. |
| Relay concurrency | FOR UPDATE SKIP LOCKED | A single relay, or LISTEN/NOTIFY | Any number of relays share the work without blocking or double-claiming rows. | Ordering is per partition key (merchant), not global. |
| Consumer | Dedupe table and balance update in one transaction; offsets committed after | Kafka transactions (exactly-once semantics) | Works with any sink, and the database transaction is the single source of truth for "applied". | Redelivery after a crash is normal; the dedupe table grows with events. |
| Correctness signal | Reconciler invariants grouped by app_version (the SHA that wrote the row) | HTTP error rate and latency only | The bugs that matter in payments return 200. Attributing rows to a SHA separates the canary's mistakes from stable's. | A full-scan check per cycle; windows and indexes keep it cheap at this size. |
| Snapshot | REPEATABLE READ, read-only, for the whole check | Separate queries at READ COMMITTED | All seven invariants see one consistent ledger, so a charge committing mid-check cannot look like a violation. | A long snapshot holds back vacuum slightly. |
| Canary analysis | Hand-written gate over Elasticsearch | Argo Rollouts or Flagger analysis | The invariants live in logs, which ELK already holds; the course requires Jenkins and Ansible; and the gate is small enough to explain line by line. | No weighted traffic split (canary gets ~1/3 by pod count); a production version would wrap the gate as a Rollouts metric provider. |
| Gate thresholds | Compare canary with stable on the same traffic (baseline) | Fixed thresholds (p99 < X ms) | A busy node or slow database moves both sides together, so it does not fail a good release. This is Kayenta's idea. | Needs enough traffic on both sides before the latency and 5xx checks may fail early. |
| Experiment hygiene | A fresh image tag per canary run | Reusing one tag across runs | Runs reusing a tag saw the previous run's violations and reported fake 5-second detections; found and fixed. | More image tags in the node's store. |
| Packaging | One FROM scratch image with every binary | One image per service; distroless | One build, one Trivy scan, one tag per commit, and every service provably on the same SHA. No shell to exploit. | Each pod carries binaries it does not run (small, static). |
| Secrets | Vault database engine: a fresh one-hour Postgres login per pod via the Agent Injector | Kubernetes Secrets with a static password | A leaked credential expires within the hour and belongs to a least-privilege role. Pods re-read the file per connection and recycle connections every 10 min. | Vault is another moving part (dev mode here, so re-run site.yml after a restart). |
| DB roles | One group role per service with only its grants | One application user | A compromised API pod cannot rewrite balances; the remediator can insert corrections but cannot update or delete. | Grants must be maintained with each migration. |
| Zero downtime | maxUnavailable 0, readiness that fails while draining, preStop sleep, graceful Shutdown, PDB | Default rolling update | Pods leave the Service endpoints before they stop accepting connections. The ablation measured what happens without it. | Each rollout takes a little longer. |
| Autoscaling | HPA on ContainerResource CPU of the app container | Pod-level CPU | The Vault sidecar's idle CPU would dilute the pod average and delay scale-out. | Needs a recent Kubernetes (fine on minikube 1.37). |
| Deploy tooling | Ansible roles rendering Jinja manifests via kubernetes.core | Helm charts or Kustomize | A course requirement, and one tool drives cluster, Vault, ELK and the app with the same variables. | Less ecosystem than Helm for the app itself (Helm is still used for Vault). |
| Repair | Compensating journal entries, recorded with a reason, published through the outbox | UPDATE the bad rows | The ledger stays append-only and auditable; balances follow through the normal event path; UNIQUE(payment, kind) makes re-runs safe. | Corrections must be understood by every invariant (they are counted in I2–I4 and I6). |
| Migrations | Expand-only, NOT VALID then VALIDATE, CREATE INDEX CONCURRENTLY, lock_timeout | Plain ALTER TABLE and CREATE INDEX | Stable pods keep serving while the canary runs against the new schema; no statement holds a write-blocking lock for long. | Two migration files and a no-transaction mode in the migrator. |
| Pipeline testing | Eleven realistic bugs behind build tags | Mutation testing (random operator flips) | Each bug is a mistake a person could make, so the result says which layer catches which class of mistake. | The bugs were chosen by hand to cover the layers; the split is not a coverage statistic. |
| Chaos | A seeded schedule of SIGKILLs, including Kafka and PostgreSQL | Chaos Mesh or Litmus | Reproducible (same seed, same schedule) and light enough for a laptop; the checker is the loadgen audit and the invariants. | Kills only; no network partitions or clock skew. |
| Logging | ELK on the host, Filebeat in the cluster | ELK inside minikube | Elasticsearch needs memory the 6 GB cluster cannot spare. | Logstash is reached through host.minikube.internal. |

## Failure modes

What happens when a component dies mid-flight, and why money stays right.

| Failure | What happens | Why money stays right |
|---|---|---|
| Client times out and retries | The retry carries the same key. If the first attempt committed, the unique index makes the retry return the stored payment (200); if not, the retry creates it. | One payment per key, whichever attempt won. The nemesis run counts how many cut requests had in fact committed: ⟪F_UNKNOWN⟫. |
| API pod killed mid-request | The transaction either committed or it did not; the client sees a cut connection and retries. | Same as above. Readiness and the PDB keep other pods serving. |
| Relay dies after publishing, before marking | On restart the row is still unpublished and is sent again. | The projector's dedupe table ignores the second copy. |
| Projector dies after its DB commit, before the offset commit | Kafka redelivers the batch. | processed_events already has those ids, so nothing is added twice (I6 checks the balances). |
| Kafka down | The API keeps taking payments; outbox rows wait. | The outbox is durable in Postgres; I5 flags rows waiting over 60 s; the relay drains them when Kafka returns. |
| PostgreSQL restarted | Requests fail with 5xx for a few seconds; clients retry with the same key. | No accepted payment is lost (WAL), and retries cannot double-charge. |
| Database password rotated by Vault | The agent rewrites the credentials file. | Every new connection reads the file; connections are recycled every 10 minutes, well inside the one-hour TTL. |
| A release computes wrong fees | Probes stay green, responses are 200. | I3 fails for the canary's SHA within seconds; the gate rolls back; remediate posts fee adjustments. |
| A release lets a retry charge twice | Only shows up when a retry reaches a different pod. | I4 fails for the SHA; rollback; remediate reverses the duplicates and refunds the customer. |
| A release writes events outside the transaction | Nothing visible without a crash. | This is the bug every layer missed. Under chaos the same pattern (the direct-publish ablation) lost ⟪F_DIRECT⟫ events, which I7 reports. |
