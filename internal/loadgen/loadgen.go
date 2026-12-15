// Package loadgen drives constant-rate charges at payments-api and proves, by auditing every
// accepted idempotency key afterwards, how many payments were lost or duplicated.
package loadgen

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Options configure a run.
type Options struct {
	Target      string
	Rate        float64 // new charges per second
	RampTo      float64 // if > Rate, the rate rises linearly to this over RampFor
	RampFor     time.Duration
	Duration    time.Duration // 0 = until ctx ends
	RetryFrac   float64       // share of accepted charges submitted again with the same key
	Merchants   int
	Customers   int
	MaxInflight int
	MaxAttempts int
	Timeout     time.Duration
	Report      time.Duration
	Rebalance   time.Duration // close idle connections this often so new pods get traffic
	AuditDelay  time.Duration
	RunID       string
	Label       string
	// AuthShare is the share of charges sent as authorizations ("capture": false). Each is then
	// captured in full (60%), captured in part (20%), voided (10%) or left to expire (10%).
	AuthShare float64
}

// Counters are cumulative for the run.
type Counters struct {
	Keys       atomic.Int64 // charges started
	Accepted   atomic.Int64 // got a 2xx for the first submission (possibly after retries)
	Failed     atomic.Int64 // never got a 2xx
	Attempts   atomic.Int64
	HTTP5xx    atomic.Int64
	HTTP4xx    atomic.Int64
	NetErrors  atomic.Int64
	Replays    atomic.Int64 // duplicate submissions answered as replays (200)
	DupCreated atomic.Int64 // duplicate submissions that created a second payment (201)
	// Unknown outcomes: an attempt failed in a way that leaves the client unsure whether the
	// charge happened (connection cut, timeout, 5xx), and a later attempt with the same key was
	// accepted. UnknownCommitted counts those where the later answer was a replay (200): the
	// earlier attempt had in fact committed, and only the idempotency key prevented a second charge.
	UnknownOutcome   atomic.Int64
	UnknownCommitted atomic.Int64
	Skipped          atomic.Int64 // not sent because MaxInflight was reached
	Audited          atomic.Int64
	Lost             atomic.Int64 // accepted, but no payment exists
	Duplicated       atomic.Int64 // extra payments beyond one per key
	Declined         atomic.Int64

	// Two-step payments (AuthShare > 0).
	Authorized   atomic.Int64
	Captured     atomic.Int64
	PartCaptured atomic.Int64
	Voided       atomic.Int64
	LeftToExpire atomic.Int64
	SettleFailed atomic.Int64 // capture/void never got a 2xx
}

// Summary is the final result of a run.
type Summary struct {
	RunID      string           `json:"run_id"`
	Label      string           `json:"label"`
	Rate       float64          `json:"target_rate"`
	DurationS  float64          `json:"duration_s"`
	Keys       int64            `json:"keys"`
	Accepted   int64            `json:"accepted"`
	Failed     int64            `json:"failed"`
	Lost       int64            `json:"lost"`
	Duplicated int64            `json:"duplicated"`
	DupCreated int64            `json:"dup_created"`
	Unknown    int64            `json:"unknown_outcome"`
	UnknownHit int64            `json:"unknown_committed"`
	Replays    int64            `json:"replays"`
	Audited    int64            `json:"audited"`
	HTTP5xx    int64            `json:"http_5xx"`
	NetErrors  int64            `json:"net_errors"`
	Skipped    int64            `json:"skipped"`
	P50        float64          `json:"p50_ms"`
	P95        float64          `json:"p95_ms"`
	P99        float64          `json:"p99_ms"`
	Max        float64          `json:"max_ms"`
	Versions   map[string]int64 `json:"versions"`

	Holds *HoldSummary `json:"holds,omitempty"`
}

// HoldSummary counts what happened to the run's authorizations.
type HoldSummary struct {
	Authorized   int64 `json:"authorized"`
	Captured     int64 `json:"captured"`
	PartCaptured int64 `json:"partially_captured"`
	Voided       int64 `json:"voided"`
	LeftToExpire int64 `json:"left_to_expire"`
	SettleFailed int64 `json:"settle_failed"`
}

// Runner executes one run.
type Runner struct {
	Opt Options
	Log *slog.Logger

	C        Counters
	lat      *Histogram
	interval atomic.Pointer[Histogram] // swapped every report interval
	client   *http.Client
	tr       *http.Transport

	vmu      sync.Mutex
	versions map[string]int64

	amu   sync.Mutex
	audit []pendingKey
}

type pendingKey struct {
	key  string
	done time.Time
}

type charge struct {
	CustomerID  string `json:"customer_id"`
	MerchantID  string `json:"merchant_id"`
	AmountMinor int64  `json:"amount_minor"`
	Capture     *bool  `json:"capture,omitempty"`
}

type apiPayment struct {
	ID     string `json:"id"`
	Status string `json:"status"`
}

// New prepares a runner.
func New(opt Options, log *slog.Logger) *Runner {
	tr := &http.Transport{MaxIdleConns: 512, MaxIdleConnsPerHost: 256, IdleConnTimeout: 30 * time.Second}
	r := &Runner{
		Opt: opt, Log: log, lat: NewHistogram(),
		tr: tr, client: &http.Client{Transport: tr, Timeout: opt.Timeout}, versions: map[string]int64{},
	}
	r.interval.Store(NewHistogram())
	return r
}

// Run drives load until Duration elapses or ctx ends, then audits every accepted key.
func (r *Runner) Run(ctx context.Context) Summary {
	start := time.Now()
	runCtx := ctx
	if r.Opt.Duration > 0 {
		var cancel context.CancelFunc
		runCtx, cancel = context.WithTimeout(ctx, r.Opt.Duration)
		defer cancel()
	}

	var wg sync.WaitGroup
	sem := make(chan struct{}, r.Opt.MaxInflight)
	auditDone := make(chan struct{})
	go func() { r.auditLoop(runCtx); close(auditDone) }()
	go r.reportLoop(runCtx)
	go r.rebalanceLoop(runCtx)

	next := time.Now()
	for i := 0; ; i++ {
		gap := time.Duration(float64(time.Second) / r.currentRate(time.Since(start)))
		if d := time.Until(next); d > 0 {
			select {
			case <-runCtx.Done():
			case <-time.After(d):
			}
		}
		if runCtx.Err() != nil {
			break
		}
		next = next.Add(gap)
		select {
		case sem <- struct{}{}:
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				defer func() { <-sem }()
				r.oneCharge(ctx, i)
			}(i)
		default:
			r.C.Skipped.Add(1)
		}
	}

	// Let in-flight charges (and their duplicate submissions) finish, then audit the rest.
	waitCh := make(chan struct{})
	go func() { wg.Wait(); close(waitCh) }()
	select {
	case <-waitCh:
	case <-time.After(60 * time.Second):
		r.Log.Warn("in-flight charges did not finish within 60s")
	}
	<-auditDone
	elapsed := time.Since(start)
	time.Sleep(r.Opt.AuditDelay)
	r.flushAudit(context.Background(), true)

	return r.summary(elapsed)
}

// currentRate is Rate, or a linear ramp from Rate to RampTo over RampFor.
func (r *Runner) currentRate(elapsed time.Duration) float64 {
	if r.Opt.RampTo <= r.Opt.Rate || r.Opt.RampFor <= 0 {
		return r.Opt.Rate
	}
	f := min(1, elapsed.Seconds()/r.Opt.RampFor.Seconds())
	return r.Opt.Rate + (r.Opt.RampTo-r.Opt.Rate)*f
}

func (r *Runner) oneCharge(ctx context.Context, i int) {
	key := fmt.Sprintf("%s-%07d", r.Opt.RunID, i)
	c := r.randomCharge()
	auth := randFloat() < r.Opt.AuthShare
	if auth {
		f := false
		c.Capture = &f
	}
	body, _ := json.Marshal(c)
	r.C.Keys.Add(1)

	accepted, unsure := false, false
	var pay apiPayment
	for attempt := 1; attempt <= r.Opt.MaxAttempts; attempt++ {
		code, out, err := r.post(ctx, "/v1/payments", key, body, attempt == 1)
		pay = out
		if err == nil && code >= 200 && code < 300 {
			accepted = true
			if unsure {
				r.C.UnknownOutcome.Add(1)
				if code == http.StatusOK {
					r.C.UnknownCommitted.Add(1)
				}
			}
			break
		}
		unsure = unsure || err != nil || code >= 500
		if err == nil && code >= 400 && code < 500 {
			break // a client error will not fix itself on retry
		}
		select {
		case <-ctx.Done():
			attempt = r.Opt.MaxAttempts
		case <-time.After(time.Duration(attempt) * 150 * time.Millisecond):
		}
	}
	if !accepted {
		r.C.Failed.Add(1)
		return
	}
	r.C.Accepted.Add(1)

	// Simulated network retry: the client never saw our 2xx, so it sends the same request again.
	if randFloat() < r.Opt.RetryFrac {
		time.Sleep(time.Duration(randInt(400)) * time.Millisecond)
		for attempt := 1; attempt <= r.Opt.MaxAttempts; attempt++ {
			code, _, err := r.post(ctx, "/v1/payments", key, body, false)
			if err == nil && code == http.StatusOK {
				r.C.Replays.Add(1)
				break
			}
			if err == nil && code == http.StatusCreated {
				r.C.DupCreated.Add(1)
				break
			}
			if err == nil && code < 500 {
				break
			}
			time.Sleep(time.Duration(attempt) * 150 * time.Millisecond)
		}
	}
	r.amu.Lock()
	r.audit = append(r.audit, pendingKey{key: key, done: time.Now()})
	r.amu.Unlock()

	if auth && pay.Status == "authorized" {
		r.settle(ctx, key, pay.ID, c.AmountMinor)
	}
}

// settle plays the merchant's side of a two-step payment: after a short wait (an order being
// packed), capture all of it, capture part of it, void it, or forget it and let it expire.
func (r *Runner) settle(ctx context.Context, key, id string, amount int64) {
	r.C.Authorized.Add(1)
	time.Sleep(time.Duration(200+randInt(2800)) * time.Millisecond)
	var path string
	var body []byte
	switch x := randFloat(); {
	case x < 0.60:
		path = "/v1/payments/" + id + "/capture"
		r.C.Captured.Add(1)
	case x < 0.80:
		// Partial: a shipped subset of the order, or the rupee amount of a hold with paise.
		part := amount - amount%100
		if part == amount || part < 100 || randFloat() < 0.5 {
			part = max(100, amount*int64(50+randInt(45))/100)
		}
		if part >= amount {
			path = "/v1/payments/" + id + "/capture"
			r.C.Captured.Add(1)
			break
		}
		path = "/v1/payments/" + id + "/capture"
		body, _ = json.Marshal(map[string]int64{"amount_minor": part})
		r.C.PartCaptured.Add(1)
	case x < 0.90:
		path = "/v1/payments/" + id + "/void"
		r.C.Voided.Add(1)
	default:
		r.C.LeftToExpire.Add(1)
		return
	}
	for attempt := 1; attempt <= r.Opt.MaxAttempts; attempt++ {
		code, _, err := r.post(ctx, path, key+"-settle", body, false)
		if err == nil && code >= 200 && code < 300 {
			return
		}
		if err == nil && code >= 400 && code < 500 {
			break
		}
		time.Sleep(time.Duration(attempt) * 150 * time.Millisecond)
	}
	r.C.SettleFailed.Add(1)
}

func (r *Runner) randomCharge() charge {
	c := charge{
		CustomerID: fmt.Sprintf("c-%04d", randInt(r.Opt.Customers)),
		MerchantID: fmt.Sprintf("m-%03d", randInt(r.Opt.Merchants)),
	}
	switch x := randFloat(); {
	case x < 0.60: // whole rupees, Rs 1 - Rs 2,000
		c.AmountMinor = int64(1+randInt(2000)) * 100
	case x < 0.99: // arbitrary paise
		c.AmountMinor = 100 + randInt64(500_000)
	case x < 0.995: // over the limit: declined
		c.AmountMinor = 6_000_000
	default: // blocked customer: declined
		c.CustomerID = fmt.Sprintf("blocked-%03d", randInt(50))
		c.AmountMinor = 10_000
	}
	return c
}

func (r *Runner) post(ctx context.Context, path, key string, body []byte, first bool) (int, apiPayment, error) {
	r.C.Attempts.Add(1)
	var out apiPayment
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, r.Opt.Target+path, bytes.NewReader(body))
	if err != nil {
		return 0, out, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", key) // also lets net/http retry the POST on a dropped idle connection
	t0 := time.Now()
	resp, err := r.client.Do(req)
	if err != nil {
		r.C.NetErrors.Add(1)
		return 0, out, err
	}
	_ = json.NewDecoder(io.LimitReader(resp.Body, 1<<16)).Decode(&out)
	_ = resp.Body.Close()
	d := time.Since(t0)
	if v := resp.Header.Get("X-App-Version"); v != "" {
		r.vmu.Lock()
		r.versions[v]++
		r.vmu.Unlock()
	}
	switch {
	case resp.StatusCode >= 500:
		r.C.HTTP5xx.Add(1)
	case resp.StatusCode >= 400:
		r.C.HTTP4xx.Add(1)
	default:
		r.lat.Record(d)
		r.interval.Load().Record(d)
		if first && out.Status == "declined" {
			r.C.Declined.Add(1)
		}
	}
	return resp.StatusCode, out, nil
}

func (r *Runner) auditLoop(ctx context.Context) {
	t := time.NewTicker(2 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			r.flushAudit(ctx, false)
		}
	}
}

// flushAudit asks the API how many payments exist for each finished key.
func (r *Runner) flushAudit(ctx context.Context, all bool) {
	cutoff := time.Now().Add(-r.Opt.AuditDelay)
	r.amu.Lock()
	var batch []pendingKey
	keep := r.audit[:0]
	for _, k := range r.audit {
		if all || k.done.Before(cutoff) {
			batch = append(batch, k)
		} else {
			keep = append(keep, k)
		}
	}
	r.audit = keep
	r.amu.Unlock()

	for len(batch) > 0 {
		chunk := batch[:min(len(batch), 1000)]
		err := r.auditChunk(ctx, chunk)
		for try := 0; all && err != nil && try < 10; try++ { // final flush: try harder
			time.Sleep(2 * time.Second)
			err = r.auditChunk(context.Background(), chunk)
		}
		if err != nil {
			r.Log.Warn("audit failed, will retry", "err", err, "keys", len(batch))
			r.amu.Lock()
			r.audit = append(r.audit, batch...)
			r.amu.Unlock()
			return
		}
		batch = batch[len(chunk):]
	}
}

func (r *Runner) auditChunk(ctx context.Context, chunk []pendingKey) error {
	keys := make([]string, len(chunk))
	for i, k := range chunk {
		keys[i] = k.key
	}
	b, _ := json.Marshal(map[string][]string{"keys": keys})
	actx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(actx, http.MethodPost, r.Opt.Target+"/v1/audit/keys", bytes.NewReader(b))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := r.client.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("audit: HTTP %d", resp.StatusCode)
	}
	var out struct {
		Counts map[string]struct {
			Total int64 `json:"total"`
		} `json:"counts"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return err
	}
	for _, k := range keys {
		c := out.Counts[k].Total
		switch {
		case c == 0:
			r.C.Lost.Add(1)
			r.Log.Error("lost payment", "idempotency_key", k)
		case c > 1:
			r.C.Duplicated.Add(c - 1)
			r.Log.Error("duplicated payment", "idempotency_key", k, "count", c)
		}
	}
	r.C.Audited.Add(int64(len(keys)))
	return nil
}

func (r *Runner) reportLoop(ctx context.Context) {
	t := time.NewTicker(r.Opt.Report)
	defer t.Stop()
	var lastKeys, last5xx, lastNet int64
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		h := r.interval.Swap(NewHistogram())
		keys, e5, ne := r.C.Keys.Load(), r.C.HTTP5xx.Load(), r.C.NetErrors.Load()
		r.Log.Info("loadgen_stats",
			"run_id", r.Opt.RunID, "label", r.Opt.Label,
			"rate", float64(keys-lastKeys)/r.Opt.Report.Seconds(),
			"p50_ms", h.Quantile(0.50), "p99_ms", h.Quantile(0.99),
			"http_5xx", e5-last5xx, "net_errors", ne-lastNet,
			"accepted_total", r.C.Accepted.Load(), "failed_total", r.C.Failed.Load(),
			"lost_total", r.C.Lost.Load(), "duplicated_total", r.C.Duplicated.Load(),
			"versions", r.versionString())
		lastKeys, last5xx, lastNet = keys, e5, ne
	}
}

func (r *Runner) rebalanceLoop(ctx context.Context) {
	if r.Opt.Rebalance <= 0 {
		return
	}
	t := time.NewTicker(r.Opt.Rebalance)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			r.tr.CloseIdleConnections()
		}
	}
}

func (r *Runner) versionString() string {
	r.vmu.Lock()
	defer r.vmu.Unlock()
	parts := make([]string, 0, len(r.versions))
	for v, n := range r.versions {
		parts = append(parts, fmt.Sprintf("%s=%d", v, n))
	}
	sort.Strings(parts)
	return strings.Join(parts, ";")
}

func (r *Runner) summary(elapsed time.Duration) Summary {
	r.vmu.Lock()
	vs := make(map[string]int64, len(r.versions))
	for k, v := range r.versions {
		vs[k] = v
	}
	r.vmu.Unlock()
	return Summary{
		RunID: r.Opt.RunID, Label: r.Opt.Label, Rate: r.Opt.Rate, DurationS: elapsed.Seconds(),
		Keys: r.C.Keys.Load(), Accepted: r.C.Accepted.Load(), Failed: r.C.Failed.Load(),
		Lost: r.C.Lost.Load(), Duplicated: r.C.Duplicated.Load(), DupCreated: r.C.DupCreated.Load(),
		Unknown: r.C.UnknownOutcome.Load(), UnknownHit: r.C.UnknownCommitted.Load(),
		Replays: r.C.Replays.Load(), Audited: r.C.Audited.Load(), HTTP5xx: r.C.HTTP5xx.Load(),
		NetErrors: r.C.NetErrors.Load(), Skipped: r.C.Skipped.Load(),
		P50: r.lat.Quantile(0.50), P95: r.lat.Quantile(0.95), P99: r.lat.Quantile(0.99), Max: r.lat.Max(),
		Versions: vs,
		Holds:    r.holds(),
	}
}

func (r *Runner) holds() *HoldSummary {
	if r.Opt.AuthShare <= 0 {
		return nil
	}
	return &HoldSummary{
		Authorized: r.C.Authorized.Load(), Captured: r.C.Captured.Load(), PartCaptured: r.C.PartCaptured.Load(),
		Voided: r.C.Voided.Load(), LeftToExpire: r.C.LeftToExpire.Load(), SettleFailed: r.C.SettleFailed.Load(),
	}
}

// CSVHeader and CSVRow write summaries to results/*.csv.
const CSVHeader = "timestamp,label,run_id,target_rate,duration_s,keys,accepted,failed,lost,duplicated,dup_created,replays,http_5xx,net_errors,skipped,p50_ms,p95_ms,p99_ms,max_ms,versions"

func (s Summary) CSVRow(ts time.Time) string {
	vs := make([]string, 0, len(s.Versions))
	for v, n := range s.Versions {
		vs = append(vs, fmt.Sprintf("%s=%d", v, n))
	}
	sort.Strings(vs)
	return fmt.Sprintf("%s,%s,%s,%.0f,%.1f,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%.2f,%.2f,%.2f,%.2f,%s",
		ts.UTC().Format(time.RFC3339), s.Label, s.RunID, s.Rate, s.DurationS, s.Keys, s.Accepted, s.Failed,
		s.Lost, s.Duplicated, s.DupCreated, s.Replays, s.HTTP5xx, s.NetErrors, s.Skipped,
		s.P50, s.P95, s.P99, s.Max, strings.Join(vs, ";"))
}

// Random numbers here only shape synthetic traffic; nothing is security sensitive.
func randFloat() float64      { return rand.Float64() } // #nosec G404 -- synthetic load
func randInt(n int) int       { return rand.IntN(n) }   // #nosec G404 -- synthetic load
func randInt64(n int64) int64 { return rand.Int64N(n) } // #nosec G404 -- synthetic load
