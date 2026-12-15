package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
)

type console struct {
	cfg  config
	log  *slog.Logger
	http *http.Client

	mu   sync.Mutex
	load string // last load-generator action, shown on the Cluster tab
}

func newConsole(cfg config, log *slog.Logger) *console {
	return &console{cfg: cfg, log: log, http: &http.Client{Timeout: 20 * time.Second}}
}

func (c *console) routes(page http.Handler) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("GET /", page)
	mux.HandleFunc("GET /api/config", c.getConfig)
	mux.HandleFunc("GET /api/overview", c.overview)
	mux.HandleFunc("GET /api/traffic", c.traffic)
	mux.HandleFunc("GET /api/invariants", c.invariants)
	mux.HandleFunc("GET /api/events", c.events)
	mux.HandleFunc("GET /api/builds", c.builds)
	mux.HandleFunc("POST /api/builds", c.runPipeline)
	mux.HandleFunc("GET /api/recent", c.recent)
	mux.HandleFunc("GET /api/ledger", c.ledger)
	mux.HandleFunc("GET /api/balances", c.balances)
	mux.HandleFunc("POST /api/charge", c.charge)
	mux.HandleFunc("POST /api/settle", c.settle)
	mux.HandleFunc("GET /api/vault", c.vault)
	mux.HandleFunc("POST /api/verify", c.verify)
	mux.HandleFunc("POST /api/admission", c.admission)
	mux.HandleFunc("POST /api/kill", c.kill)
	mux.HandleFunc("GET /api/load", c.loadStatus)
	mux.HandleFunc("POST /api/load", c.loadAction)
	return localOnly(mux)
}

// localOnly refuses requests whose Host or Origin is not this machine, so a web page open in the same
// browser cannot drive the console (DNS rebinding, cross-site POSTs).
func localOnly(h http.Handler) http.Handler {
	ok := func(host string) bool {
		host = strings.Split(host, ":")[0]
		return host == "127.0.0.1" || host == "localhost"
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !ok(r.Host) {
			http.Error(w, "forbidden host", http.StatusForbidden)
			return
		}
		if o := r.Header.Get("Origin"); o != "" {
			u, err := url.Parse(o)
			if err != nil || !ok(u.Host) {
				http.Error(w, "forbidden origin", http.StatusForbidden)
				return
			}
		}
		h.ServeHTTP(w, r)
	})
}

// ---------- helpers ----------

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func fail(w http.ResponseWriter, err error) {
	writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
}

func readBody(r *http.Request, v any) error {
	dec := json.NewDecoder(io.LimitReader(r.Body, 16<<10))
	dec.DisallowUnknownFields()
	return dec.Decode(v)
}

// run executes a fixed tool (kubectl, cosign, ansible-playbook) with arguments built by this file from
// constants and validated input; nothing goes through a shell.
func (c *console) run(ctx context.Context, timeout time.Duration, dir, name string, args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, name, args...) // #nosec G204 G702 -- callers pass a constant binary; user input is validated first
	cmd.Dir = dir
	var out, errb bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errb
	err := cmd.Run()
	if err != nil {
		msg := strings.TrimSpace(errb.String())
		if msg == "" {
			msg = strings.TrimSpace(out.String())
		}
		return out.String(), fmt.Errorf("%s: %w: %s", name, err, msg)
	}
	return out.String(), nil
}

func (c *console) kubectl(ctx context.Context, args ...string) (string, error) {
	return c.run(ctx, 30*time.Second, c.cfg.Repo, "kubectl", append([]string{"--context", c.cfg.Context}, args...)...)
}

// psqlJSON runs one read-only query that returns a single JSON value. Values are inlined only after
// validation (UUIDs parsed, role names matched against a strict pattern).
func (c *console) psqlJSON(ctx context.Context, sql string, v any) error {
	out, err := c.kubectl(ctx, "-n", c.cfg.Namespace, "exec", "postgres-0", "-c", "postgres", "--",
		"psql", "-U", "postgres", "-d", "tally", "-At", "-v", "ON_ERROR_STOP=1",
		"-c", "SET default_transaction_read_only = on; "+sql)
	if err != nil {
		return err
	}
	// psql echoes "SET" for the first statement; the rest is the JSON value (json_agg spans lines).
	return json.Unmarshal([]byte(strings.TrimPrefix(strings.TrimSpace(out), "SET")), v)
}

func (c *console) es(ctx context.Context, body string, v any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.cfg.ESURL+"/tally-logs-*/_search", strings.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.http.Do(req) // #nosec G107 -- configured local Elasticsearch URL
	if err != nil {
		return fmt.Errorf("elasticsearch: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("elasticsearch %d: %s", resp.StatusCode, b)
	}
	return json.NewDecoder(resp.Body).Decode(v)
}

var (
	reName = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)
	reRole = regexp.MustCompile(`^v-[A-Za-z0-9-]{1,60}$`)
	reKey  = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,100}$`)
)

// ---------- config and overview ----------

func (c *console) getConfig(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"kibana":    c.cfg.KibanaURL + "/app/dashboards#/view/tally-ops",
		"jenkins":   c.cfg.JenkinsURL + "/job/" + c.cfg.JenkinsJob + "/",
		"github":    c.cfg.GitHubURL,
		"dockerhub": c.cfg.DockerHubURL,
		"status":    "http://127.0.0.1:" + c.cfg.APIPort + "/",
		"context":   c.cfg.Context,
	})
}

type k8sList struct {
	Items []struct {
		Kind     string `json:"kind"`
		Metadata struct {
			Name              string            `json:"name"`
			Labels            map[string]string `json:"labels"`
			CreationTimestamp time.Time         `json:"creationTimestamp"`
		} `json:"metadata"`
		Spec struct {
			Replicas    *int `json:"replicas"`
			MinReplicas int  `json:"minReplicas"`
			MaxReplicas int  `json:"maxReplicas"`
			Template    struct {
				Spec struct {
					Containers []struct {
						Image string `json:"image"`
					} `json:"containers"`
				} `json:"spec"`
			} `json:"template"`
			Containers []struct {
				Name  string `json:"name"`
				Image string `json:"image"`
			} `json:"containers"`
		} `json:"spec"`
		Status struct {
			Phase           string `json:"phase"`
			ReadyReplicas   int    `json:"readyReplicas"`
			CurrentReplicas int    `json:"currentReplicas"`
			DesiredReplicas int    `json:"desiredReplicas"`
			Active          int    `json:"active"`
			Succeeded       int    `json:"succeeded"`
			CurrentMetrics  []struct {
				ContainerResource struct {
					Current struct {
						AverageUtilization *int `json:"averageUtilization"`
					} `json:"current"`
				} `json:"containerResource"`
			} `json:"currentMetrics"`
			ContainerStatuses []struct {
				Name         string `json:"name"`
				Ready        bool   `json:"ready"`
				RestartCount int    `json:"restartCount"`
			} `json:"containerStatuses"`
		} `json:"status"`
	} `json:"items"`
}

func (c *console) overview(w http.ResponseWriter, r *http.Request) {
	out, err := c.kubectl(r.Context(), "-n", c.cfg.Namespace, "get", "deploy,statefulset,pod,hpa,job", "-o", "json")
	if err != nil {
		fail(w, err)
		return
	}
	var l k8sList
	if err := json.Unmarshal([]byte(out), &l); err != nil {
		fail(w, err)
		return
	}
	type workload struct {
		Kind, Name, Version, Image string
		Replicas, Ready            int
	}
	type pod struct {
		Name, App, Version, Track, Phase string
		Ready                            bool
		Restarts                         int
		AgeS                             int
		Sidecar                          bool
	}
	var res struct {
		Workloads []workload
		Pods      []pod
		HPA       map[string]any
		Jobs      []map[string]any
	}
	for _, it := range l.Items {
		switch it.Kind {
		case "Deployment", "StatefulSet":
			img := ""
			if cs := it.Spec.Template.Spec.Containers; len(cs) > 0 {
				img = cs[0].Image
			}
			n := 0
			if it.Spec.Replicas != nil {
				n = *it.Spec.Replicas
			}
			res.Workloads = append(res.Workloads, workload{it.Kind, it.Metadata.Name, it.Metadata.Labels["version"], img, n, it.Status.ReadyReplicas})
		case "Pod":
			if it.Status.Phase == "Succeeded" {
				continue
			}
			p := pod{Name: it.Metadata.Name, App: it.Metadata.Labels["app"], Version: it.Metadata.Labels["version"],
				Track: it.Metadata.Labels["track"], Phase: it.Status.Phase, Ready: len(it.Status.ContainerStatuses) > 0,
				AgeS: int(time.Since(it.Metadata.CreationTimestamp).Seconds())}
			for _, cs := range it.Status.ContainerStatuses {
				p.Ready = p.Ready && cs.Ready
				p.Restarts += cs.RestartCount
				if cs.Name == "vault-agent" {
					p.Sidecar = true
				}
			}
			res.Pods = append(res.Pods, p)
		case "HorizontalPodAutoscaler":
			cpu := -1
			for _, m := range it.Status.CurrentMetrics {
				if u := m.ContainerResource.Current.AverageUtilization; u != nil {
					cpu = *u
				}
			}
			res.HPA = map[string]any{"name": it.Metadata.Name, "min": it.Spec.MinReplicas, "max": it.Spec.MaxReplicas,
				"current": it.Status.CurrentReplicas, "desired": it.Status.DesiredReplicas, "cpu": cpu}
		case "Job":
			res.Jobs = append(res.Jobs, map[string]any{"name": it.Metadata.Name, "app": it.Metadata.Labels["app"],
				"active": it.Status.Active, "succeeded": it.Status.Succeeded, "age_s": int(time.Since(it.Metadata.CreationTimestamp).Seconds())})
		}
	}
	sort.Slice(res.Pods, func(i, j int) bool { return res.Pods[i].Name < res.Pods[j].Name })
	writeJSON(w, http.StatusOK, res)
}

// ---------- Elasticsearch views ----------

// traffic: requests, 5xx and p99 latency per release and track over the last minute (what the gate compares).
func (c *console) traffic(w http.ResponseWriter, r *http.Request) {
	q := `{"size":0,"query":{"bool":{"filter":[{"term":{"msg":"http_request"}},{"term":{"route":"POST /v1/payments"}},
	  {"range":{"@timestamp":{"gte":"now-60s"}}}]}},
	  "aggs":{"v":{"terms":{"field":"app_version","size":10},"aggs":{"t":{"terms":{"field":"track","size":3},
	  "aggs":{"p":{"percentiles":{"field":"latency_ms","percents":[50,99]}},"e":{"filter":{"range":{"status":{"gte":500}}}}}}}}}}`
	var resp struct {
		Aggregations struct {
			V struct {
				Buckets []struct {
					Key string `json:"key"`
					T   struct {
						Buckets []struct {
							Key      string `json:"key"`
							DocCount int    `json:"doc_count"`
							P        struct {
								Values map[string]*float64 `json:"values"`
							} `json:"p"`
							E struct {
								DocCount int `json:"doc_count"`
							} `json:"e"`
						} `json:"buckets"`
					} `json:"t"`
				} `json:"buckets"`
			} `json:"v"`
		} `json:"aggregations"`
	}
	if err := c.es(r.Context(), q, &resp); err != nil {
		fail(w, err)
		return
	}
	var rows []map[string]any
	for _, v := range resp.Aggregations.V.Buckets {
		for _, t := range v.T.Buckets {
			rows = append(rows, map[string]any{"version": v.Key, "track": t.Key, "requests": t.DocCount, "errors5xx": t.E.DocCount,
				"p50": t.P.Values["50.0"], "p99": t.P.Values["99.0"]})
		}
	}
	writeJSON(w, http.StatusOK, rows)
}

// invariants: the latest result of each invariant for each release (and "global") in the last 40 s.
func (c *console) invariants(w http.ResponseWriter, r *http.Request) {
	q := `{"size":0,"query":{"bool":{"filter":[{"term":{"msg":"invariant_check"}},{"range":{"@timestamp":{"gte":"now-40s"}}}]}},
	  "aggs":{"v":{"terms":{"field":"app_version","size":20},"aggs":{"i":{"terms":{"field":"invariant","size":10},
	  "aggs":{"last":{"top_hits":{"size":1,"sort":[{"@timestamp":"desc"}],"_source":["violations","checked","@timestamp"]}}}}}}}}`
	var resp struct {
		Aggregations struct {
			V struct {
				Buckets []struct {
					Key string `json:"key"`
					I   struct {
						Buckets []struct {
							Key  string `json:"key"`
							Last struct {
								Hits struct {
									Hits []struct {
										Source map[string]any `json:"_source"`
									} `json:"hits"`
								} `json:"hits"`
							} `json:"last"`
						} `json:"buckets"`
					} `json:"i"`
				} `json:"buckets"`
			} `json:"v"`
		} `json:"aggregations"`
	}
	if err := c.es(r.Context(), q, &resp); err != nil {
		fail(w, err)
		return
	}
	out := map[string]map[string]any{}
	for _, v := range resp.Aggregations.V.Buckets {
		out[v.Key] = map[string]any{}
		for _, i := range v.I.Buckets {
			if h := i.Last.Hits.Hits; len(h) > 0 {
				out[v.Key][i.Key] = h[0].Source
			}
		}
	}
	writeJSON(w, http.StatusOK, out)
}

// events: deploy events from Jenkins and remediation plans, newest first.
func (c *console) events(w http.ResponseWriter, r *http.Request) {
	q := `{"size":25,"sort":[{"@timestamp":"desc"}],"query":{"bool":{"filter":[{"terms":{"msg":["deploy_event","remediation_plan","remediation_applied"]}},
	  {"range":{"@timestamp":{"gte":"now-7d"}}}]}},
	  "_source":["@timestamp","msg","event","app_version","build","reason","bad_version","payments_by_version","fee_adjustments","duplicate_reversals","hold_releases","applied"]}`
	var resp struct {
		Hits struct {
			Hits []struct {
				Source map[string]any `json:"_source"`
			} `json:"hits"`
		} `json:"hits"`
	}
	if err := c.es(r.Context(), q, &resp); err != nil {
		fail(w, err)
		return
	}
	rows := make([]map[string]any, 0, len(resp.Hits.Hits))
	for _, h := range resp.Hits.Hits {
		rows = append(rows, h.Source)
	}
	writeJSON(w, http.StatusOK, rows)
}

// recent: the last payment requests the API logged, so any of them can be opened in the ledger view.
func (c *console) recent(w http.ResponseWriter, r *http.Request) {
	q := `{"size":12,"sort":[{"@timestamp":"desc"}],"query":{"bool":{"filter":[{"term":{"msg":"http_request"}},
	  {"exists":{"field":"payment_id"}},{"range":{"@timestamp":{"gte":"now-1h"}}}]}},
	  "_source":["@timestamp","payment_id","payment_status","status","route","app_version","track","latency_ms","retried"]}`
	var resp struct {
		Hits struct {
			Hits []struct {
				Source map[string]any `json:"_source"`
			} `json:"hits"`
		} `json:"hits"`
	}
	if err := c.es(r.Context(), q, &resp); err != nil {
		fail(w, err)
		return
	}
	rows := make([]map[string]any, 0, len(resp.Hits.Hits))
	for _, h := range resp.Hits.Hits {
		rows = append(rows, h.Source)
	}
	writeJSON(w, http.StatusOK, rows)
}

// ---------- Jenkins ----------

func (c *console) jenkins(ctx context.Context, client *http.Client, method, path string, hdr map[string]string) (*http.Response, error) {
	if c.cfg.JenkinsToken == "" {
		return nil, errors.New("JENKINS_TOKEN is not set (scripts/console.sh reads it from ~/.jenkins)")
	}
	req, err := http.NewRequestWithContext(ctx, method, c.cfg.JenkinsURL+path, nil)
	if err != nil {
		return nil, err
	}
	req.SetBasicAuth(c.cfg.JenkinsUser, c.cfg.JenkinsToken)
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	return client.Do(req) // #nosec G107 -- configured local Jenkins URL
}

func (c *console) builds(w http.ResponseWriter, r *http.Request) {
	resp, err := c.jenkins(r.Context(), c.http, http.MethodGet, "/job/"+c.cfg.JenkinsJob+"/wfapi/runs", nil)
	if err != nil {
		fail(w, err)
		return
	}
	defer resp.Body.Close()
	var runs []struct {
		ID              string `json:"id"`
		Status          string `json:"status"`
		StartTimeMillis int64  `json:"startTimeMillis"`
		DurationMillis  int64  `json:"durationMillis"`
		Stages          []struct {
			Name           string `json:"name"`
			Status         string `json:"status"`
			DurationMillis int64  `json:"durationMillis"`
		} `json:"stages"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&runs); err != nil {
		fail(w, fmt.Errorf("jenkins %d: %w", resp.StatusCode, err))
		return
	}
	if len(runs) > 8 {
		runs = runs[:8]
	}
	writeJSON(w, http.StatusOK, map[string]any{"runs": runs, "url": c.cfg.JenkinsURL + "/job/" + c.cfg.JenkinsJob + "/"})
}

// runPipeline starts the same job a GitHub push starts.
func (c *console) runPipeline(w http.ResponseWriter, r *http.Request) {
	jar, _ := cookiejar.New(nil)
	client := &http.Client{Timeout: 20 * time.Second, Jar: jar}
	resp, err := c.jenkins(r.Context(), client, http.MethodGet, "/crumbIssuer/api/json", nil)
	if err != nil {
		fail(w, err)
		return
	}
	var crumb struct {
		Crumb             string `json:"crumb"`
		CrumbRequestField string `json:"crumbRequestField"`
	}
	err = json.NewDecoder(resp.Body).Decode(&crumb)
	_ = resp.Body.Close()
	if err != nil {
		fail(w, fmt.Errorf("jenkins crumb: %w", err))
		return
	}
	resp, err = c.jenkins(r.Context(), client, http.MethodPost,
		"/job/"+c.cfg.JenkinsJob+"/buildWithParameters?SKIP_CANARY=false&CANARY_WINDOW=180",
		map[string]string{crumb.CrumbRequestField: crumb.Crumb})
	if err != nil {
		fail(w, err)
		return
	}
	_ = resp.Body.Close()
	if resp.StatusCode >= 300 {
		fail(w, fmt.Errorf("jenkins answered %s", resp.Status))
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"queued": resp.Header.Get("Location")})
}

// ---------- payments ----------

func (c *console) api(ctx context.Context, method, path, key string, body any) (int, http.Header, json.RawMessage, error) {
	var rd io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return 0, nil, nil, err
		}
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, "http://127.0.0.1:"+c.cfg.APIPort+path, rd)
	if err != nil {
		return 0, nil, nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	resp, err := c.http.Do(req) // #nosec G107 -- local port-forward to the payments API
	if err != nil {
		return 0, nil, nil, fmt.Errorf("payments API (port-forward on %s): %w", c.cfg.APIPort, err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if !json.Valid(b) {
		b, _ = json.Marshal(string(b))
	}
	return resp.StatusCode, resp.Header, b, err
}

type chargeReq struct {
	Key        string `json:"key"`
	CustomerID string `json:"customer_id"`
	MerchantID string `json:"merchant_id"`
	Amount     int64  `json:"amount_minor"`
	Capture    bool   `json:"capture"`
}

func (c *console) charge(w http.ResponseWriter, r *http.Request) {
	var in chargeReq
	if err := readBody(r, &in); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if !reKey.MatchString(in.Key) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "idempotency key: letters, digits and . _ : - only"})
		return
	}
	body := map[string]any{"customer_id": in.CustomerID, "merchant_id": in.MerchantID, "amount_minor": in.Amount, "currency": "INR"}
	if !in.Capture {
		body["capture"] = false
	}
	start := time.Now()
	code, hdr, resp, err := c.api(r.Context(), http.MethodPost, "/v1/payments", in.Key, body)
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"http": code, "replayed": hdr.Get("Idempotent-Replayed") == "true",
		"ms": time.Since(start).Milliseconds(), "body": resp, "sent": body})
}

type settleReq struct {
	ID     string `json:"id"`
	Action string `json:"action"`
	Key    string `json:"key"`
	Amount *int64 `json:"amount_minor"`
}

func (c *console) settle(w http.ResponseWriter, r *http.Request) {
	var in settleReq
	if err := readBody(r, &in); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	id, err := uuid.Parse(in.ID)
	if err != nil || (in.Action != "capture" && in.Action != "void") || !reKey.MatchString(in.Key) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "need a payment id, action capture|void and a key"})
		return
	}
	var body any
	if in.Action == "capture" && in.Amount != nil {
		body = map[string]int64{"amount_minor": *in.Amount}
	}
	code, hdr, resp, err := c.api(r.Context(), http.MethodPost, "/v1/payments/"+id.String()+"/"+in.Action, in.Key, body)
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"http": code, "replayed": hdr.Get("Idempotent-Replayed") == "true", "body": resp})
}

// ledger: one payment with its journal entries and postings, its events through the outbox and the
// projector, and any corrections, straight from PostgreSQL.
func (c *console) ledger(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(r.URL.Query().Get("id"))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "not a payment id"})
		return
	}
	p := "'" + id.String() + "'"
	sql := `SELECT json_build_object(
	 'payment', (SELECT row_to_json(x) FROM (SELECT id, status, customer_id, merchant_id, amount_minor, fee_minor, captured_minor,
	     app_version, settled_version, created_at, authorized_until, settled_at, client_key FROM payments WHERE id = ` + p + `) x),
	 'entries', (SELECT coalesce(json_agg(e ORDER BY e.created_at), '[]') FROM (
	     SELECT je.id, je.kind, je.created_at,
	       (SELECT json_agg(json_build_object('account', account_id, 'amount', amount_minor) ORDER BY id) FROM postings WHERE entry_id = je.id) AS postings
	     FROM journal_entries je WHERE je.payment_id = ` + p + `) e),
	 'events', (SELECT coalesce(json_agg(o ORDER BY o.id), '[]') FROM (
	     SELECT o.id, o.event_id, o.payload->>'type' AS type, o.created_at, o.published_at, pe.processed_at
	     FROM outbox o LEFT JOIN processed_events pe ON pe.event_id = o.event_id WHERE o.payment_id = ` + p + `) o),
	 'corrections', (SELECT coalesce(json_agg(c), '[]') FROM corrections c WHERE c.payment_id = ` + p + `))`
	var res json.RawMessage
	if err := c.psqlJSON(r.Context(), sql, &res); err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (c *console) balances(w http.ResponseWriter, r *http.Request) {
	var res json.RawMessage
	if err := c.psqlJSON(r.Context(), `SELECT coalesce(json_agg(b ORDER BY b.merchant_id), '[]') FROM
	  (SELECT merchant_id, balance_minor, updated_at FROM merchant_balances) b`, &res); err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

// ---------- Vault and the supply chain ----------

var services = []string{"payments-api", "outbox-relay", "balance-projector", "reconciler"}

// vault: the database login Vault issued to each service's pod (username only, never the password) and
// when PostgreSQL will stop accepting it.
func (c *console) vault(w http.ResponseWriter, r *http.Request) {
	type row struct {
		Service, Pod, Username string
		ValidUntil             string `json:",omitempty"`
		Error                  string `json:",omitempty"`
	}
	rows := make([]row, len(services))
	var wg sync.WaitGroup
	for i, s := range services {
		wg.Go(func() {
			rows[i].Service = s
			pod, err := c.kubectl(r.Context(), "-n", c.cfg.Namespace, "get", "pod", "-l", "app="+s,
				"--field-selector=status.phase=Running", "-o", "jsonpath={.items[0].metadata.name}")
			if err != nil || !reName.MatchString(strings.TrimSpace(pod)) {
				rows[i].Error = "no running pod"
				return
			}
			rows[i].Pod = strings.TrimSpace(pod)
			out, err := c.kubectl(r.Context(), "-n", c.cfg.Namespace, "exec", rows[i].Pod, "-c", "vault-agent", "--", "cat", "/vault/secrets/db.json")
			if err != nil {
				rows[i].Error = "no Vault sidecar"
				return
			}
			var creds struct {
				Username string `json:"username"`
			}
			if json.Unmarshal([]byte(out), &creds) == nil && reRole.MatchString(creds.Username) {
				rows[i].Username = creds.Username
			}
		})
	}
	wg.Wait()
	var names []string
	for _, r := range rows {
		if r.Username != "" {
			names = append(names, "'"+r.Username+"'")
		}
	}
	if len(names) > 0 {
		var valid map[string]string
		if err := c.psqlJSON(r.Context(), `SELECT coalesce(json_object_agg(rolname, rolvaliduntil), '{}') FROM pg_roles WHERE rolname IN (`+
			strings.Join(names, ",")+`)`, &valid); err == nil {
			for i := range rows {
				rows[i].ValidUntil = valid[rows[i].Username]
			}
		}
	}
	writeJSON(w, http.StatusOK, rows)
}

// runningImage is the digest-pinned image the stable payments-api pods run.
func (c *console) runningImage(ctx context.Context) (string, error) {
	out, err := c.kubectl(ctx, "-n", c.cfg.Namespace, "get", "pod", "-l", "app=payments-api,track=stable",
		"-o", "jsonpath={.items[0].spec.containers[0].image}")
	ref := strings.TrimSpace(out)
	if err == nil && !strings.Contains(ref, "@sha256:") {
		err = fmt.Errorf("running image %q is not pinned to a digest", ref)
	}
	return ref, err
}

// verify checks the running image's signature and SBOM attestation against the public half of the
// Vault Transit key (cosign.pub in the repository).
func (c *console) verify(w http.ResponseWriter, r *http.Request) {
	ref, err := c.runningImage(r.Context())
	if err != nil {
		fail(w, err)
		return
	}
	key := filepath.Join(c.cfg.Repo, "cosign.pub")
	sig, sigErr := c.run(r.Context(), 90*time.Second, c.cfg.Repo, "cosign", "verify", "--key", key, "--insecure-ignore-tlog", "--new-bundle-format=false", ref)
	_, attErr := c.run(r.Context(), 90*time.Second, c.cfg.Repo, "cosign", "verify-attestation", "--key", key, "--insecure-ignore-tlog", "--type", "spdxjson", ref)
	res := map[string]any{"image": ref, "signature": sigErr == nil, "sbom": attErr == nil}
	if sigErr != nil {
		res["signature_error"] = sigErr.Error()
	} else {
		var s []map[string]any
		if json.Unmarshal([]byte(sig), &s) == nil && len(s) > 0 {
			res["signed"] = s[0]["critical"]
		}
	}
	if attErr != nil {
		res["sbom_error"] = attErr.Error()
	}
	writeJSON(w, http.StatusOK, res)
}

// admission asks the API server (dry run: nothing is created) whether it would admit a pod with a given
// image: the pipeline's signed image, an image that was pushed without the pipeline, or a foreign image.
func (c *console) admission(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Case string `json:"case"`
	}
	if err := readBody(r, &in); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	var image string
	switch in.Case {
	case "signed":
		ref, err := c.runningImage(r.Context())
		if err != nil {
			fail(w, err)
			return
		}
		image, _, _ = strings.Cut(ref, "@") // the tag only: the policy resolves and pins the digest
	case "unsigned":
		image = "docker.io/deepya123/tally:6281abc" // pushed before signing existed, never signed
	case "foreign":
		image = "docker.io/library/nginx:1.27"
	case "export-key":
		// The Transit key is not exportable: even Vault's root token cannot read it.
		out, err := c.kubectl(r.Context(), "-n", "vault", "exec", "vault-0", "--", "vault", "read", "transit/export/signing-key/tally-cosign")
		writeJSON(w, http.StatusOK, map[string]any{"case": in.Case, "admitted": err == nil, "output": firstLines(out+errText(err), 6)})
		return
	default:
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "case: signed | unsigned | foreign | export-key"})
		return
	}
	out, err := c.kubectl(r.Context(), "-n", c.cfg.Namespace, "run", "viva-admission-test", "--image="+image,
		"--restart=Never", "--dry-run=server", "-o", "jsonpath={.spec.containers[0].image}")
	writeJSON(w, http.StatusOK, map[string]any{"case": in.Case, "image": image, "admitted": err == nil, "output": firstLines(out+errText(err), 8)})
}

func errText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func firstLines(s string, n int) string {
	lines := strings.Split(strings.TrimSpace(s), "\n")
	if len(lines) > n {
		lines = lines[:n]
	}
	return strings.Join(lines, "\n")
}

// ---------- chaos and load ----------

// kill deletes one pod of a service (SIGTERM, then the controller replaces it), for showing recovery.
func (c *console) kill(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Pod string `json:"pod"`
	}
	if err := readBody(r, &in); err != nil || !reName.MatchString(in.Pod) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "need a pod name"})
		return
	}
	allowed := append([]string{"kafka-0", "postgres-0"}, services...)
	ok := false
	for _, a := range allowed {
		ok = ok || in.Pod == a || strings.HasPrefix(in.Pod, a+"-")
	}
	if !ok {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "only Tally's own pods can be killed here"})
		return
	}
	out, err := c.kubectl(r.Context(), "-n", c.cfg.Namespace, "delete", "pod", in.Pod, "--wait=false")
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"output": strings.TrimSpace(out)})
}

func (c *console) loadStatus(w http.ResponseWriter, r *http.Request) {
	q := `{"size":1,"sort":[{"@timestamp":"desc"}],"query":{"bool":{"filter":[{"term":{"msg":"loadgen_stats"}},{"range":{"@timestamp":{"gte":"now-30s"}}}]}}}`
	var resp struct {
		Hits struct {
			Hits []struct {
				Source map[string]any `json:"_source"`
			} `json:"hits"`
		} `json:"hits"`
	}
	err := c.es(r.Context(), q, &resp)
	c.mu.Lock()
	res := map[string]any{"action": c.load}
	c.mu.Unlock()
	if err == nil && len(resp.Hits.Hits) > 0 {
		res["stats"] = resp.Hits.Hits[0].Source
	}
	writeJSON(w, http.StatusOK, res)
}

// loadAction starts the in-cluster load generator (the same Ansible playbook the pipeline uses) or stops it.
func (c *console) loadAction(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Rate      int     `json:"rate"`
		Minutes   int     `json:"minutes"`
		AuthShare float64 `json:"auth_share"`
		Stop      bool    `json:"stop"`
	}
	if err := readBody(r, &in); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if in.Stop {
		out, err := c.kubectl(r.Context(), "-n", c.cfg.Namespace, "delete", "job", "-l", "app=loadgen", "--wait=false")
		c.setLoad("stopped " + time.Now().Format("15:04:05"))
		if err != nil {
			fail(w, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"output": strings.TrimSpace(out)})
		return
	}
	if in.Rate < 1 || in.Rate > 1000 || in.Minutes < 1 || in.Minutes > 60 || in.AuthShare < 0 || in.AuthShare > 1 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "rate 1-1000 req/s, 1-60 minutes, auth share 0-1"})
		return
	}
	ref, err := c.runningImage(r.Context())
	if err != nil {
		fail(w, err)
		return
	}
	repoTag, _, _ := strings.Cut(ref, "@")
	i := strings.LastIndex(repoTag, ":")
	repo, tag := strings.TrimPrefix(repoTag[:i], "docker.io/"), repoTag[i+1:]
	c.setLoad(fmt.Sprintf("starting %d req/s for %d min (%s)…", in.Rate, in.Minutes, tag))
	bg := context.WithoutCancel(r.Context()) // the playbook outlives this request
	go func() {
		ctx, cancel := context.WithTimeout(bg, 3*time.Minute)
		defer cancel()
		_, err := c.run(ctx, 3*time.Minute, filepath.Join(c.cfg.Repo, "ansible"), "ansible-playbook", "loadgen.yml",
			"-e", "image_repo="+repo, "-e", "image_tag="+tag, "-e", "loadgen_rate="+strconv.Itoa(in.Rate),
			"-e", fmt.Sprintf("loadgen_duration=%dm", in.Minutes), "-e", "loadgen_auth_share="+strconv.FormatFloat(in.AuthShare, 'f', 2, 64))
		if err != nil {
			c.setLoad("start failed: " + firstLines(err.Error(), 3))
			return
		}
		c.setLoad(fmt.Sprintf("running %d req/s for %d min since %s", in.Rate, in.Minutes, time.Now().Format("15:04:05")))
	}()
	writeJSON(w, http.StatusAccepted, map[string]string{"status": "starting"})
}

func (c *console) setLoad(s string) {
	c.mu.Lock()
	c.load = s
	c.mu.Unlock()
}

// portForward keeps a kubectl port-forward to the payments-api Service open, restarting it when the pod
// behind it goes away (for example after "kill pod").
func (c *console) portForward(ctx context.Context) {
	for ctx.Err() == nil {
		cmd := exec.CommandContext(ctx, "kubectl", "--context", c.cfg.Context, "-n", c.cfg.Namespace, // #nosec G204 -- fixed args
			"port-forward", "svc/payments-api", c.cfg.APIPort+":80")
		if err := cmd.Run(); err != nil && ctx.Err() == nil {
			c.log.Warn("port-forward ended; restarting", "err", err)
		}
		select {
		case <-ctx.Done():
		case <-time.After(2 * time.Second):
		}
	}
}
