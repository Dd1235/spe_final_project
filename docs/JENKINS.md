# Jenkins setup (one time)

Jenkins runs on the host (`brew services start jenkins-lts`, http://localhost:8080) as your user,
so it shares your `~/.kube/config`, Docker (Colima) context and `~/.tally/vault_pass`.

## 1. Tools on the PATH

The pipeline adds `/opt/homebrew/bin` and `~/go/bin` to `PATH`. Install once:

```bash
brew install go kubectl helm minikube ansible trivy gitleaks
go install github.com/securego/gosec/v2/cmd/gosec@latest
go install golang.org/x/vuln/cmd/govulncheck@latest
ansible-galaxy collection install kubernetes.core community.general
```

## 2. Plugins

Pipeline, Git, GitHub, Credentials Binding, JUnit, Workspace Cleanup, Email Extension (optional).

## 3. Credentials (Manage Jenkins → Credentials → System → Global)

| ID | Kind | Used for |
|---|---|---|
| `vault-role-id` | Secret text | AppRole role_id; the pipeline logs in to Vault and reads the Docker Hub token from `secret/tally/dockerhub` |
| `vault-secret-id` | Secret text | AppRole secret_id |
| `dockerhub-creds` | Username + password | Fallback when the two Vault credentials are absent or Vault is down |

To use Vault for Docker Hub, put the token into Vault once and print the AppRole IDs:

```bash
DOCKERHUB_USERNAME=deepya123 DOCKERHUB_TOKEN=dckr_pat_... FORCE=1 scripts/bootstrap_secrets.sh   # re-creates secrets/vault.yml
(cd ansible && ansible-playbook site.yml --tags vault)                                                # writes secret/tally/dockerhub
scripts/vault_jenkins_approle.sh                                                                       # prints the two IDs for Jenkins
```

`FORCE=1` also generates a new Postgres password; on an existing cluster keep the old file and
add the two Docker Hub lines with `ansible-vault edit ansible/secrets/vault.yml` instead.

## 4. The job

New Item → **Pipeline** named `tally`:

- Build Triggers: tick **GitHub hook trigger for GITScm polling**
- Pipeline → Definition: *Pipeline script from SCM*, Git, `https://github.com/Dd1235/spe_final_project.git`,
  branch `*/main`, Script Path `jenkins/Jenkinsfile`

Run it once by hand so Jenkins registers the trigger. The first build of an empty cluster deploys straight
to stable (there is nothing to compare a canary against); every later build goes through the canary gate.

## 5. Webhook (GitHub → Jenkins)

Jenkins listens on localhost, so expose it with ngrok:

```bash
ngrok http 127.0.0.1:8080 --url=<your-static-ngrok-domain>
```

GitHub → repository Settings → Webhooks → Add webhook:
Payload URL `https://<your-ngrok-domain>/github-webhook/`, content type `application/json`, event *Just the push event*.
A green tick on the delivery means Jenkins accepted it. If a delivery fails while ngrok was down, use
**Redeliver** on that delivery after restarting ngrok.

## 6. What a build does

| Stage | Fails the build when |
|---|---|
| Static checks & security scans | `gofmt` diff, `go vet`, any gosec finding, a reachable vulnerability (govulncheck), a secret in git history (gitleaks) |
| Unit & property tests | any test fails (`-race` on) |
| Integration tests | any PostgreSQL-backed test fails (a throwaway `postgres:16-alpine` container per build) |
| Trivy image scan | a fixable CRITICAL vulnerability in the image |
| Deploy canary | migrations or the canary rollout fail |
| Canary analysis → Roll back | any invariant violation for the canary's version, no traffic, or a 5xx rate or p99 latency worse than the stable pods on the same traffic; the rollback archives a `remediate` dry run (`remediation-plan.txt`) |
| Promote | the rolling update of stable fails |

Deploy events (`canary_started`, `promoted`, `rollback`, `build_failed`) go to Logstash on port 8095 and show
in the Kibana dashboard's *Deploy events* panel.
