package remediation_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Dd1235/spe_final_project/internal/payments"
	"github.com/Dd1235/spe_final_project/internal/projector"
	"github.com/Dd1235/spe_final_project/internal/reconciler"
	"github.com/Dd1235/spe_final_project/internal/remediation"
	"github.com/Dd1235/spe_final_project/internal/testdb"
)

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

// project drains the outbox straight into the projector, standing in for relay + Kafka.
func project(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	ctx := context.Background()
	rows, err := pool.Query(ctx, `UPDATE outbox SET published_at = now() WHERE published_at IS NULL RETURNING payload`)
	if err != nil {
		t.Fatal(err)
	}
	var recs []*kgo.Record
	for rows.Next() {
		var b []byte
		if err := rows.Scan(&b); err != nil {
			t.Fatal(err)
		}
		recs = append(recs, &kgo.Record{Value: b})
	}
	rows.Close()
	if _, _, err := (&projector.Projector{Pool: pool, Log: quiet}).Apply(ctx, recs); err != nil {
		t.Fatal(err)
	}
}

// violations sums I1-I4 for one version and I1/I6 globally.
func violations(t *testing.T, pool *pgxpool.Pool, version string) map[string]int64 {
	t.Helper()
	r := &reconciler.Reconciler{Pool: pool, Window: 10 * time.Minute, Log: quiet, Report: quiet}
	res, err := r.Check(context.Background(), true)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]int64{}
	for _, x := range res {
		if x.AppVersion == version || x.AppVersion == reconciler.Global {
			out[x.Invariant] += x.Violations
		}
	}
	return out
}

func exec(t *testing.T, pool *pgxpool.Pool, sql string, args ...any) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), sql, args...); err != nil {
		t.Fatal(err)
	}
}

func TestRemediationRepairsWhatABadReleaseWrote(t *testing.T) {
	pool := testdb.New(t)
	ctx := context.Background()

	good := &payments.Service{Pool: pool, Version: "good"}
	bad := &payments.Service{Pool: pool, Version: "bad"}
	for i := range 10 {
		if _, _, err := good.Charge(ctx, payments.ChargeRequest{ClientKey: fmt.Sprintf("g%d", i), CustomerID: "c", MerchantID: "m1", AmountMinor: 150_000}); err != nil {
			t.Fatal(err)
		}
	}
	var badIDs []string
	for i := range 10 {
		p, _, err := bad.Charge(ctx, payments.ChargeRequest{ClientKey: fmt.Sprintf("b%d", i), CustomerID: "c", MerchantID: fmt.Sprintf("m%d", i%2+1), AmountMinor: int64(120_000 + i*7_919)})
		if err != nil {
			t.Fatal(err)
		}
		badIDs = append(badIDs, p.ID.String())
	}
	project(t, pool)

	// The fee bug: four of the bad release's charges took one paisa too much, consistently in
	// the payment row and in the postings (as the float32 build does). b9 is one of them, and its
	// duplicate below inherits the wrong fee: the reversal must undo the fee actually charged,
	// and no later plan may adjust the fee of a charge already refunded.
	for _, id := range append(badIDs[:3:3], badIDs[9]) {
		exec(t, pool, `UPDATE payments SET fee_minor = fee_minor + 1 WHERE id = $1`, id)
		// One statement, so the entry is never unbalanced at commit (the trigger would refuse).
		exec(t, pool, `UPDATE postings SET amount_minor = amount_minor + CASE WHEN account_id = 'platform:fees' THEN 1 ELSE -1 END
			WHERE (account_id LIKE 'merchant:%' OR account_id = 'platform:fees')
			  AND entry_id = (SELECT id FROM journal_entries WHERE payment_id = $1)`, id)
		exec(t, pool, `UPDATE merchant_balances SET balance_minor = balance_minor - 1
			WHERE merchant_id = (SELECT merchant_id FROM payments WHERE id = $1)`, id)
	}
	// The idempotency bug: a retry of b9 reached another pod and was charged again.
	exec(t, pool, `INSERT INTO payments (id, idempotency_key, client_key, request_hash, customer_id, merchant_id,
			currency, amount_minor, fee_minor, status, app_version, created_at)
		SELECT gen_random_uuid(), 'pod-2/' || idempotency_key, client_key, request_hash, customer_id, merchant_id,
			currency, amount_minor, fee_minor, status, app_version, created_at + interval '1 second'
		FROM payments WHERE id = $1`, badIDs[9])
	exec(t, pool, `WITH dup AS (SELECT id, customer_id, merchant_id, amount_minor, fee_minor FROM payments
			WHERE idempotency_key LIKE 'pod-2/%'),
		e AS (INSERT INTO journal_entries (id, payment_id) SELECT gen_random_uuid(), id FROM dup RETURNING id, payment_id)
		INSERT INTO postings (entry_id, account_id, amount_minor)
		SELECT e.id, a.account, a.amount FROM e JOIN dup ON dup.id = e.payment_id
		CROSS JOIN LATERAL (VALUES ('customer:' || dup.customer_id, -dup.amount_minor),
			('merchant:' || dup.merchant_id, dup.amount_minor - dup.fee_minor), ('platform:fees', dup.fee_minor)) a(account, amount)`)
	exec(t, pool, `INSERT INTO processed_events (event_id, payment_id) SELECT gen_random_uuid(), id FROM payments WHERE idempotency_key LIKE 'pod-2/%'`)
	exec(t, pool, `UPDATE merchant_balances b SET balance_minor = balance_minor + d.amount_minor - d.fee_minor
		FROM payments d WHERE d.idempotency_key LIKE 'pod-2/%' AND b.merchant_id = d.merchant_id`)

	before := violations(t, pool, "bad")
	if before["I3"] != 5 || before["I4"] != 2 {
		t.Fatalf("setup: want I3=5 and I4=2 before remediation, got %v", before)
	}

	plan, err := remediation.Plan(ctx, pool, "bad")
	if err != nil {
		t.Fatal(err)
	}
	if plan.FeeAdjustments != 4 || plan.DuplicateReversals != 1 || plan.PaymentsByVersion != 11 {
		t.Fatalf("plan: %+v", plan)
	}
	if plan.CustomerRefunds != 120_000+9*7_919 {
		t.Fatalf("refund %d", plan.CustomerRefunds)
	}
	var n int
	_ = pool.QueryRow(ctx, `SELECT count(*) FROM corrections`).Scan(&n)
	if n != 0 {
		t.Fatal("dry run wrote corrections")
	}
	if _, err := remediation.Apply(ctx, pool, plan, ""); err == nil {
		t.Fatal("apply without a reason must fail")
	}

	done, err := remediation.Apply(ctx, pool, plan, "INC-1, approved by test")
	if err != nil {
		t.Fatal(err)
	}
	if done.Applied != 5 || done.Skipped != 0 {
		t.Fatalf("apply: %+v", done)
	}
	project(t, pool)

	after := violations(t, pool, "bad")
	for _, inv := range []string{"I1", "I2", "I3", "I4", "I6"} {
		if after[inv] != 0 {
			t.Fatalf("%s still violated after remediation: %v", inv, after)
		}
	}
	if g := violations(t, pool, "good"); g["I3"]+g["I4"]+g["I2"] != 0 {
		t.Fatalf("good version disturbed: %v", g)
	}

	// Idempotent: nothing left to plan, and replaying the old plan corrects nothing twice.
	again, err := remediation.Plan(ctx, pool, "bad")
	if err != nil {
		t.Fatal(err)
	}
	if len(again.Findings) != 0 || again.AlreadyCorrected != 5 {
		t.Fatalf("re-plan: %+v", again)
	}
	replay, err := remediation.Apply(ctx, pool, plan, "INC-1 replay")
	if err != nil {
		t.Fatal(err)
	}
	if replay.Applied != 0 || replay.Skipped != 5 {
		t.Fatalf("replay: %+v", replay)
	}
}

// Two-step payments end to end: clean holds pass I8; a capture by a bad release that leaves paise
// in the clearing account fails I8 for that release (not for the release that authorized), and a
// hold_release correction drains it. The leak is written by hand exactly as the seeded
// capture_drops_dust fault writes it, so this test runs in a normal build.
func TestHoldLeftInClearingIsCaughtAndReleased(t *testing.T) {
	pool := testdb.New(t)
	ctx := context.Background()
	good := &payments.Service{Pool: pool, Version: "good"}
	auth := func(key string, amount int64) payments.Payment {
		t.Helper()
		capture := false
		p, _, err := good.Charge(ctx, payments.ChargeRequest{ClientKey: key, CustomerID: "c-1", MerchantID: "m-1", AmountMinor: amount, Capture: &capture})
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	for i := 0; i < 6; i++ {
		p := auth(fmt.Sprintf("h%d", i), 10_050)
		var err error
		switch i % 3 {
		case 0:
			_, _, err = good.Capture(ctx, p.ID, "cap", nil)
		case 1:
			amt := int64(10_000) // the rupee amount: leaves 50 paise to release
			_, _, err = good.Capture(ctx, p.ID, "cap", &amt)
		default:
			_, _, err = good.Void(ctx, p.ID, "void")
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	auth("open", 7_000) // still held
	project(t, pool)
	if v := violations(t, pool, "good"); v["I8"] != 0 || v["I2"] != 0 || v["I3"] != 0 || v["I6"] != 0 {
		t.Fatalf("clean holds: %v", v)
	}

	// Release "bad" captures 10,000 of a 10,050 hold the way capture_drops_dust does.
	leak := auth("leak", 10_050)
	exec(t, pool, `
		WITH upd AS (UPDATE payments SET status = 'captured', captured_minor = 10000, fee_minor = $2,
		             settled_version = 'bad', settled_at = now() WHERE id = $1),
		     ev AS (INSERT INTO outbox (event_id, payment_id, merchant_id, payload)
		            VALUES ($3, $1, 'm-1', jsonb_build_object('event_id', $3::uuid, 'type', 'payment.captured', 'payment_id', $1::uuid,
		                    'merchant_id', 'm-1', 'merchant_amount_minor', 10000 - $2::bigint))),
		     je AS (INSERT INTO journal_entries (id, payment_id, kind, event_id) VALUES (gen_random_uuid(), $1, 'capture', $3) RETURNING id)
		INSERT INTO postings (entry_id, account_id, amount_minor)
		SELECT je.id, a, v FROM je, (VALUES ('clearing:holds', -10000::bigint), ('merchant:m-1', 10000 - $2::bigint), ('platform:fees', $2::bigint)) x(a, v)`,
		leak.ID, int64(292), uuid.New())
	project(t, pool)
	if v := violations(t, pool, "bad"); v["I8"] != 2 { // the payment, plus the global clearing check
		t.Fatalf("leak: want I8 for bad + global, got %v", v)
	}
	if v := violations(t, pool, "good"); v["I8"] != 1 { // only the global check: good settled nothing wrong
		t.Fatalf("leak must not be blamed on the authorizing release: %v", v)
	}

	plan, err := remediation.Plan(ctx, pool, "bad")
	if err != nil {
		t.Fatal(err)
	}
	if plan.HoldReleases != 1 || plan.CustomerRefunds != 50 {
		t.Fatalf("plan: %+v", plan)
	}
	if _, err := remediation.Apply(ctx, pool, plan, "test: release stranded paise"); err != nil {
		t.Fatal(err)
	}
	project(t, pool)
	if v := violations(t, pool, "bad"); v["I8"] != 0 || v["I1"] != 0 || v["I6"] != 0 {
		t.Fatalf("after hold_release: %v", v)
	}
	if again, _ := remediation.Plan(ctx, pool, "bad"); again.HoldReleases != 0 {
		t.Fatalf("re-plan found %d hold releases", again.HoldReleases)
	}
}
