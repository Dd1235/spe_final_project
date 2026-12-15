// Command remediate repairs what a rolled-back release wrote to the ledger.
//
//	remediate -version <bad app_version>                      # dry run: print the plan
//	remediate -version <bad app_version> -apply -reason "..."  # post the corrections
//
// The dry run only reads. Applying needs a reason (incident id, approver), which is stored with
// every correction. Run the dry run, have someone else read it, then apply: the same two-step
// review Stripe describes for ledger repairs.
package main

import (
	"encoding/json"
	"flag"
	"os"

	"github.com/Dd1235/spe_final_project/internal/app"
	"github.com/Dd1235/spe_final_project/internal/remediation"
)

func main() {
	version := flag.String("version", "", "app_version (image tag) of the release to remediate")
	apply := flag.Bool("apply", false, "post the corrections (default: dry run)")
	reason := flag.String("reason", "", "why, and who approved it; required with -apply")
	out := flag.String("out", "", "write the full report as JSON to this file")
	sample := flag.Int("sample", 10, "findings to include in the log line")
	flag.Parse()

	env := app.Setup("remediate")
	defer env.Stop()
	if *version == "" {
		env.Log.Error("-version is required")
		os.Exit(2)
	}
	pool := env.OpenDB(2)
	defer pool.Close()

	rep, err := remediation.Plan(env.Ctx, pool, *version)
	if err != nil {
		env.Fatal("plan", err)
	}
	msg := "remediation_plan"
	if *apply {
		if rep, err = remediation.Apply(env.Ctx, pool, rep, *reason); err != nil {
			env.Fatal("apply", err)
		}
		msg = "remediation_applied"
	}
	shown := rep.Findings
	if len(shown) > *sample {
		shown = shown[:*sample]
	}
	env.Log.Info(msg, "bad_version", rep.BadVersion, "payments_by_version", rep.PaymentsByVersion,
		"fee_adjustments", rep.FeeAdjustments, "duplicate_reversals", rep.DuplicateReversals, "hold_releases", rep.HoldReleases,
		"merchant_delta_minor", rep.MerchantDeltaMinor, "customer_refunds_minor", rep.CustomerRefunds,
		"already_corrected", rep.AlreadyCorrected, "applied", rep.Applied, "skipped", rep.Skipped,
		"sample", shown)
	if *out != "" {
		b, err := json.MarshalIndent(rep, "", "  ")
		if err != nil {
			env.Fatal("report", err)
		}
		if err := os.WriteFile(*out, b, 0o600); err != nil {
			env.Fatal("report", err)
		}
	}
}
