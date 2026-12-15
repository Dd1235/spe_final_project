package payments_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/Dd1235/spe_final_project/internal/fees"
	"github.com/Dd1235/spe_final_project/internal/ledger"
	"github.com/Dd1235/spe_final_project/internal/payments"
)

func authReq(key string, amount int64) payments.ChargeRequest {
	r := req(key, amount)
	capture := false
	r.Capture = &capture
	return r
}

func ptr(v int64) *int64 { return &v }

// clearing is what the clearing account holds for one payment (every entry of it, corrections included).
func clearing(t *testing.T, s *payments.Service, id uuid.UUID) int64 {
	return count(t, s, `SELECT COALESCE(sum(po.amount_minor), 0) FROM postings po
		JOIN journal_entries je ON je.id = po.entry_id WHERE je.payment_id = $1 AND po.account_id = $2`, id, ledger.ClearingAccount)
}

func account(t *testing.T, s *payments.Service, acct string) int64 {
	return count(t, s, `SELECT COALESCE(sum(amount_minor), 0) FROM postings WHERE account_id = $1`, acct)
}

func TestAuthorizeHoldsMoneyInClearing(t *testing.T) {
	s := newService(t)
	p, _, err := s.Charge(context.Background(), authReq("a1", 10_000))
	if err != nil {
		t.Fatal(err)
	}
	if p.Status != payments.StatusAuthorized || p.FeeMinor != 0 || p.AuthorizedUntil == nil {
		t.Fatalf("unexpected authorization %+v", p)
	}
	if h := clearing(t, s, p.ID); h != 10_000 {
		t.Fatalf("clearing holds %d, want 10000", h)
	}
	if n := count(t, s, `SELECT count(*) FROM journal_entries WHERE payment_id = $1 AND kind = 'authorization'`, p.ID); n != 1 {
		t.Fatalf("authorization entries = %d", n)
	}
	if n := count(t, s, `SELECT count(*) FROM outbox WHERE payment_id = $1 AND payload->>'type' = 'payment.authorized'`, p.ID); n != 1 {
		t.Fatalf("authorized events = %d", n)
	}
	// An authorization and a one-step charge are different requests: one key cannot be both.
	if _, _, err := s.Charge(context.Background(), req("a1", 10_000)); !errors.Is(err, payments.ErrKeyReuse) {
		t.Fatalf("charge reusing an authorization's key: %v", err)
	}
}

func TestPartialCaptureReleasesTheRestAndChargesFeeOnCaptured(t *testing.T) {
	s := newService(t)
	ctx := context.Background()
	p, _, err := s.Charge(ctx, authReq("a1", 10_000))
	if err != nil {
		t.Fatal(err)
	}
	c, replayed, err := s.Capture(ctx, p.ID, "cap-1", ptr(6_000))
	if err != nil || replayed {
		t.Fatalf("capture: %v replayed=%v", err, replayed)
	}
	fee := fees.Compute(6_000)
	if c.Status != payments.StatusCaptured || *c.CapturedMinor != 6_000 || c.FeeMinor != fee || c.SettledVersion != "test-sha" {
		t.Fatalf("unexpected capture %+v", c)
	}
	if h := clearing(t, s, p.ID); h != 0 {
		t.Fatalf("clearing still holds %d after capture", h)
	}
	if got := account(t, s, ledger.CustomerPrefix+"c-1"); got != -6_000 {
		t.Fatalf("customer paid %d, want 6000", -got)
	}
	if got := account(t, s, ledger.MerchantPrefix+"m-1"); got != 6_000-fee {
		t.Fatalf("merchant got %d, want %d", got, 6_000-fee)
	}
	if n := count(t, s, `SELECT count(*) FROM outbox WHERE payment_id = $1 AND payload->>'type' = 'payment.captured'
		AND (payload->>'merchant_amount_minor')::bigint = $2`, p.ID, 6_000-fee); n != 1 {
		t.Fatalf("captured events with the merchant amount = %d", n)
	}
}

func TestCaptureIsIdempotentPerKey(t *testing.T) {
	s := newService(t)
	ctx := context.Background()
	p, _, err := s.Charge(ctx, authReq("a1", 10_000))
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.Capture(ctx, p.ID, "cap-1", nil); err != nil {
		t.Fatal(err)
	}
	again, replayed, err := s.Capture(ctx, p.ID, "cap-1", nil)
	if err != nil || !replayed || *again.CapturedMinor != 10_000 {
		t.Fatalf("retried capture: %+v replayed=%v err=%v", again, replayed, err)
	}
	if _, _, err := s.Capture(ctx, p.ID, "cap-1", ptr(5_000)); !errors.Is(err, payments.ErrKeyReuse) {
		t.Fatalf("same key, different amount: %v", err)
	}
	if _, _, err := s.Capture(ctx, p.ID, "cap-2", nil); !errors.Is(err, payments.ErrNotAuthorized) {
		t.Fatalf("second capture with a new key: %v", err)
	}
	if _, _, err := s.Void(ctx, p.ID, "void-1"); !errors.Is(err, payments.ErrNotAuthorized) {
		t.Fatalf("void after capture: %v", err)
	}
	if n := count(t, s, `SELECT count(*) FROM journal_entries WHERE payment_id = $1 AND kind = 'capture'`, p.ID); n != 1 {
		t.Fatalf("capture entries = %d", n)
	}
}

func TestCaptureRejectsBadAmountsAndOneStepCharges(t *testing.T) {
	s := newService(t)
	ctx := context.Background()
	p, _, err := s.Charge(ctx, authReq("a1", 10_000))
	if err != nil {
		t.Fatal(err)
	}
	var verr payments.ValidationError
	if _, _, err := s.Capture(ctx, p.ID, "cap-1", ptr(10_001)); !errors.As(err, &verr) {
		t.Fatalf("capture above the authorized amount: %v", err)
	}
	charge, _, err := s.Charge(ctx, req("c1", 10_000))
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.Capture(ctx, charge.ID, "cap-2", nil); !errors.Is(err, payments.ErrNotAuthorized) {
		t.Fatalf("capturing a one-step charge: %v", err)
	}
	if _, _, err := s.Void(ctx, uuid.New(), "void-1"); !errors.Is(err, payments.ErrNotFound) {
		t.Fatalf("voiding an unknown payment: %v", err)
	}
}

// A capture and a void race for the same hold: the row lock lets exactly one settle it.
func TestCaptureRacingVoidSettlesOnce(t *testing.T) {
	s := newService(t)
	ctx := context.Background()
	for round := 0; round < 10; round++ {
		p, _, err := s.Charge(ctx, authReq(uuid.NewString(), 10_000))
		if err != nil {
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		var captured, voided atomic.Int32
		for i := 0; i < 8; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				if i%2 == 0 {
					if _, _, err := s.Capture(ctx, p.ID, "cap", nil); err == nil {
						captured.Add(1)
					} else if !errors.Is(err, payments.ErrNotAuthorized) {
						t.Error(err)
					}
					return
				}
				if _, _, err := s.Void(ctx, p.ID, "void"); err == nil {
					voided.Add(1)
				} else if !errors.Is(err, payments.ErrNotAuthorized) {
					t.Error(err)
				}
			}(i)
		}
		wg.Wait()
		if (captured.Load() > 0) == (voided.Load() > 0) {
			t.Fatalf("round %d: %d captures and %d voids succeeded; want exactly one kind", round, captured.Load(), voided.Load())
		}
		if n := count(t, s, `SELECT count(*) FROM journal_entries WHERE payment_id = $1 AND kind IN ('capture', 'release')`, p.ID); n != 1 {
			t.Fatalf("round %d: %d settling entries", round, n)
		}
		if h := clearing(t, s, p.ID); h != 0 {
			t.Fatalf("round %d: clearing holds %d", round, h)
		}
	}
}

// Two pods sweep at once: SKIP LOCKED splits the work and nothing expires twice.
func TestExpirySweepOnTwoPodsExpiresEachHoldOnce(t *testing.T) {
	s := newService(t)
	s.AuthTTL = time.Millisecond
	ctx := context.Background()
	for i := 0; i < 40; i++ {
		if _, _, err := s.Charge(ctx, authReq(uuid.NewString(), int64(1_000+i))); err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(20 * time.Millisecond)
	var wg sync.WaitGroup
	var total atomic.Int64
	for pod := 0; pod < 2; pod++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				n, err := s.ExpireDue(ctx, 7)
				if err != nil {
					t.Error(err)
					return
				}
				total.Add(int64(n))
				if n == 0 {
					return
				}
			}
		}()
	}
	wg.Wait()
	if total.Load() != 40 {
		t.Fatalf("expired %d holds, want 40", total.Load())
	}
	if n := count(t, s, `SELECT count(*) FROM journal_entries WHERE kind = 'release'`); n != 40 {
		t.Fatalf("release entries = %d", n)
	}
	if n := count(t, s, `SELECT count(*) FROM payments WHERE status = 'expired' AND settled_version = 'test-sha'`); n != 40 {
		t.Fatalf("expired payments = %d", n)
	}
	if h := account(t, s, ledger.ClearingAccount); h != 0 {
		t.Fatalf("clearing holds %d after every hold expired", h)
	}
	if got := account(t, s, ledger.CustomerPrefix+"c-1"); got != 0 {
		t.Fatalf("customer is down %d after every hold expired", -got)
	}
}
