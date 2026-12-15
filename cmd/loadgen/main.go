// Command loadgen sends constant-rate charges to payments-api and reports lost, duplicated
// and failed payments plus latency percentiles.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/google/uuid"

	"github.com/Dd1235/spe_final_project/internal/buildinfo"
	"github.com/Dd1235/spe_final_project/internal/loadgen"
	"github.com/Dd1235/spe_final_project/internal/logging"
)

func main() {
	var o loadgen.Options
	var out string
	flag.StringVar(&o.Target, "target", envOr("LOADGEN_TARGET", "http://localhost:8080"), "payments-api base URL")
	flag.Float64Var(&o.Rate, "rate", 50, "new charges per second")
	flag.Float64Var(&o.RampTo, "ramp-to", 0, "ramp the rate linearly up to this value (0 = constant rate)")
	flag.DurationVar(&o.RampFor, "ramp-for", 0, "how long the ramp takes")
	flag.DurationVar(&o.Duration, "duration", time.Minute, "run length (0 = until SIGTERM)")
	flag.Float64Var(&o.RetryFrac, "retry-frac", 0.10, "share of accepted charges re-submitted with the same idempotency key")
	flag.IntVar(&o.Merchants, "merchants", 25, "number of merchants")
	flag.IntVar(&o.Customers, "customers", 1000, "number of customers")
	flag.IntVar(&o.MaxInflight, "max-inflight", 512, "cap on concurrent charges (excess is counted as skipped)")
	flag.IntVar(&o.MaxAttempts, "max-attempts", 4, "attempts per charge on 5xx / network error")
	flag.DurationVar(&o.Timeout, "timeout", 5*time.Second, "per-request timeout")
	flag.DurationVar(&o.Report, "report", 10*time.Second, "stats interval")
	flag.DurationVar(&o.Rebalance, "rebalance", time.Second, "close idle connections this often (spreads load to new pods)")
	flag.DurationVar(&o.AuditDelay, "audit-delay", 3*time.Second, "wait before auditing a finished key")
	flag.StringVar(&o.Label, "label", "adhoc", "experiment label written to the CSV")
	flag.Float64Var(&o.AuthShare, "auth-share", 0, "share of charges sent as authorizations, then captured, voided or left to expire")
	flag.StringVar(&out, "out", "", "append the summary as a CSV row to this file")
	strict := flag.Bool("strict", false, "exit with status 2 if any payment was lost or duplicated")
	flag.Parse()
	o.RunID = "lg-" + uuid.NewString()[:8]

	pod, _ := os.Hostname()
	log := logging.New("loadgen", buildinfo.AppVersion(), pod)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	log.Info("loadgen started", "run_id", o.RunID, "target", o.Target, "rate", o.Rate, "duration", o.Duration.String(), "label", o.Label)
	s := loadgen.New(o, log).Run(ctx)

	b, _ := json.Marshal(s)
	log.Info("loadgen_summary", "summary", json.RawMessage(b))
	fmt.Fprintf(os.Stderr, "\n%s  %.0f req/s for %.0fs\n  charges %d  accepted %d  failed %d\n  LOST %d  DUPLICATED %d  (dup created on retry %d, replays %d)\n  5xx %d  net errors %d  skipped %d\n  latency p50 %.1fms  p95 %.1fms  p99 %.1fms  max %.1fms\n  versions %v\n",
		s.RunID, s.Rate, s.DurationS, s.Keys, s.Accepted, s.Failed, s.Lost, s.Duplicated, s.DupCreated, s.Replays,
		s.HTTP5xx, s.NetErrors, s.Skipped, s.P50, s.P95, s.P99, s.Max, s.Versions)
	if h := s.Holds; h != nil {
		fmt.Fprintf(os.Stderr, "  holds: authorized %d  captured %d  partly captured %d  voided %d  left to expire %d  settle failed %d\n",
			h.Authorized, h.Captured, h.PartCaptured, h.Voided, h.LeftToExpire, h.SettleFailed)
	}

	if out != "" {
		if err := appendCSV(out, s); err != nil {
			log.Error("write csv", "err", err)
			os.Exit(1)
		}
	}
	if *strict && (s.Lost > 0 || s.Duplicated > 0) {
		os.Exit(2)
	}
}

func appendCSV(path string, s loadgen.Summary) error {
	path = filepath.Clean(path)
	_, statErr := os.Stat(path)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	defer f.Close()
	if os.IsNotExist(statErr) {
		if _, err := fmt.Fprintln(f, loadgen.CSVHeader); err != nil {
			return err
		}
	}
	_, err = fmt.Fprintln(f, s.CSVRow(time.Now()))
	return err
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}
