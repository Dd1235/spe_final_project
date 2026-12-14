package reconciler_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/Dd1235/spe_final_project/internal/payments"
	"github.com/Dd1235/spe_final_project/internal/reconciler"
	"github.com/Dd1235/spe_final_project/internal/testdb"
)

type key struct{ inv, version string }

func check(t *testing.T, r *reconciler.Reconciler) map[key]reconciler.Result {
	t.Helper()
	res, err := r.Check(context.Background(), true)
	if err != nil {
		t.Fatal(err)
	}
	out := map[key]reconciler.Result{}
	for _, x := range res {
		out[key{x.Invariant, x.AppVersion}] = x
	}
	return out
}

func TestInvariantsCleanThenEachTamperIsCaught(t *testing.T) {
	pool := testdb.New(t)
	ctx := context.Background()
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	r := &reconciler.Reconciler{Pool: pool, Window: 10 * time.Minute, Log: quiet, Report: quiet}

	good := &payments.Service{Pool: pool, Version: "good"}
	var ids []uuid.UUID
	for i := 0; i < 20; i++ {
		p, _, err := good.Charge(ctx, payments.ChargeRequest{
			ClientKey: fmt.Sprintf("k%d", i), CustomerID: "c", MerchantID: fmt.Sprintf("m%d", i%3), AmountMinor: int64(500 + i*1000)})
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, p.ID)
	}

	res := check(t, r)
	for _, inv := range []string{"I1", "I2", "I3", "I4"} {
		x, ok := res[key{inv, "good"}]
		if !ok || x.Violations != 0 || x.Checked == 0 {
			t.Fatalf("%s for good version: %+v (present=%v)", inv, x, ok)
		}
	}
	for _, inv := range []string{"I1", "I5", "I6", "I7"} {
		if x := res[key{inv, reconciler.Global}]; x.Violations != 0 {
			t.Fatalf("%s global: %+v", inv, x)
		}
	}

	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, sql, args...); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}

	// I3: a release that stores a fee one paisa off (entries still balance).
	bad := &payments.Service{Pool: pool, Version: "bad"}
	p, _, err := bad.Charge(ctx, payments.ChargeRequest{ClientKey: "fee", CustomerID: "c", MerchantID: "m0", AmountMinor: 500})
	if err != nil {
		t.Fatal(err)
	}
	exec(`UPDATE payments SET fee_minor = fee_minor - 1 WHERE id = $1`, p.ID)
	if x := check(t, r)[key{"I3", "bad"}]; x.Violations != 1 {
		t.Fatalf("I3 not caught: %+v", x)
	}
	if x := check(t, r)[key{"I3", "good"}]; x.Violations != 0 {
		t.Fatalf("I3 blamed the wrong version: %+v", x)
	}

	// I4: the same client key and body stored twice under different scoped keys.
	exec(`INSERT INTO payments (id, idempotency_key, client_key, request_hash, customer_id, merchant_id, amount_minor, fee_minor, status, app_version)
		SELECT gen_random_uuid(), 'bypass-' || gen_random_uuid()::text, client_key, request_hash, customer_id, merchant_id, amount_minor, fee_minor, status, 'bad'
		FROM payments WHERE id = $1`, ids[0])
	res = check(t, r)
	if x := res[key{"I4", "bad"}]; x.Violations != 1 {
		t.Fatalf("I4 not caught for bad: %+v", x)
	}
	// ... and the duplicate has no journal entry, which is I2.
	if x := res[key{"I2", "bad"}]; x.Violations != 1 {
		t.Fatalf("I2 not caught: %+v", x)
	}

	// I5: an outbox row stuck for two minutes.
	exec(`UPDATE outbox SET created_at = now() - interval '2 minutes' WHERE id = (SELECT min(id) FROM outbox)`)
	if x := check(t, r)[key{"I5", reconciler.Global}]; x.Violations != 1 {
		t.Fatalf("I5 not caught: %+v", x)
	}

	// I7: a payment three minutes old that never reached the projector.
	exec(`UPDATE payments SET created_at = now() - interval '3 minutes' WHERE id = $1`, ids[1])
	if x := check(t, r)[key{"I7", reconciler.Global}]; x.Violations != 1 {
		t.Fatalf("I7 not caught: %+v", x)
	}

	// I6: a projected balance that does not match the ledger.
	exec(`INSERT INTO merchant_balances (merchant_id, balance_minor) VALUES ('m1', 42)`)
	if x := check(t, r)[key{"I6", reconciler.Global}]; x.Violations != 1 {
		t.Fatalf("I6 not caught: %+v", x)
	}
}
