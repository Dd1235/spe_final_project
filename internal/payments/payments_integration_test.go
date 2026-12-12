package payments_test

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/google/uuid"

	"github.com/Dd1235/spe_final_project/internal/fees"
	"github.com/Dd1235/spe_final_project/internal/payments"
	"github.com/Dd1235/spe_final_project/internal/testdb"
)

func newService(t *testing.T) *payments.Service {
	return &payments.Service{Pool: testdb.New(t), Version: "test-sha"}
}

func req(key string, amount int64) payments.ChargeRequest {
	return payments.ChargeRequest{ClientKey: key, CustomerID: "c-1", MerchantID: "m-1", AmountMinor: amount}
}

func count(t *testing.T, s *payments.Service, sql string, args ...any) int64 {
	t.Helper()
	var n int64
	if err := s.Pool.QueryRow(context.Background(), sql, args...).Scan(&n); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
	return n
}

func TestChargeWritesBalancedEntryAndOutboxRow(t *testing.T) {
	s := newService(t)
	p, replayed, err := s.Charge(context.Background(), req("k1", 10_000))
	if err != nil || replayed {
		t.Fatalf("charge: %v replayed=%v", err, replayed)
	}
	if p.Status != payments.StatusSucceeded || p.FeeMinor != fees.Compute(10_000) || p.AppVersion != "test-sha" {
		t.Fatalf("unexpected payment %+v", p)
	}
	if n := count(t, s, `SELECT count(*) FROM journal_entries WHERE payment_id = $1`, p.ID); n != 1 {
		t.Fatalf("journal entries = %d", n)
	}
	if n := count(t, s, `SELECT count(*) FROM postings`); n != 3 {
		t.Fatalf("postings = %d", n)
	}
	if n := count(t, s, `SELECT COALESCE(SUM(amount_minor),0) FROM postings`); n != 0 {
		t.Fatalf("postings sum = %d", n)
	}
	if n := count(t, s, `SELECT count(*) FROM outbox WHERE payment_id = $1 AND payload->>'type' = 'payment.succeeded'`, p.ID); n != 1 {
		t.Fatalf("outbox rows = %d", n)
	}
}

func TestReplayReturnsStoredPayment(t *testing.T) {
	s := newService(t)
	first, _, err := s.Charge(context.Background(), req("k1", 2_500))
	if err != nil {
		t.Fatal(err)
	}
	again, replayed, err := s.Charge(context.Background(), req("k1", 2_500))
	if err != nil || !replayed || again.ID != first.ID {
		t.Fatalf("replay: err=%v replayed=%v id %s vs %s", err, replayed, again.ID, first.ID)
	}
	if n := count(t, s, `SELECT count(*) FROM payments`); n != 1 {
		t.Fatalf("payments = %d", n)
	}
}

func TestKeyReuseWithDifferentBodyIsRejected(t *testing.T) {
	s := newService(t)
	if _, _, err := s.Charge(context.Background(), req("k1", 2_500)); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.Charge(context.Background(), req("k1", 2_600)); !errors.Is(err, payments.ErrKeyReuse) {
		t.Fatalf("want ErrKeyReuse, got %v", err)
	}
}

func TestSameKeyDifferentMerchantsAreIndependent(t *testing.T) {
	s := newService(t)
	a := req("shared", 1_000)
	b := req("shared", 1_000)
	b.MerchantID = "m-2"
	pa, _, err := s.Charge(context.Background(), a)
	if err != nil {
		t.Fatal(err)
	}
	pb, replayed, err := s.Charge(context.Background(), b)
	if err != nil || replayed || pa.ID == pb.ID {
		t.Fatalf("merchant scoping broken: err=%v replayed=%v", err, replayed)
	}
}

// Fifty concurrent submissions of one key produce exactly one payment and one ledger entry.
func TestConcurrentDuplicatesResolveToOneWinner(t *testing.T) {
	s := newService(t)
	const n = 50
	ids := make([]uuid.UUID, n)
	var created int
	var mu sync.Mutex
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			p, replayed, err := s.Charge(context.Background(), req("race", 7_700))
			if err != nil {
				t.Errorf("charge %d: %v", i, err)
				return
			}
			ids[i] = p.ID
			if !replayed {
				mu.Lock()
				created++
				mu.Unlock()
			}
		}(i)
	}
	wg.Wait()
	if created != 1 {
		t.Fatalf("%d submissions created a payment, want 1", created)
	}
	for _, id := range ids {
		if id != ids[0] {
			t.Fatalf("different payment ids returned: %s vs %s", id, ids[0])
		}
	}
	if c := count(t, s, `SELECT count(*) FROM journal_entries`); c != 1 {
		t.Fatalf("journal entries = %d", c)
	}
}

func TestDeclinedChargeHasNoLedgerEntry(t *testing.T) {
	s := newService(t)
	p, _, err := s.Charge(context.Background(), req("big", payments.DeclineLimitMinor+1))
	if err != nil {
		t.Fatal(err)
	}
	if p.Status != payments.StatusDeclined || p.FeeMinor != 0 || p.DeclineReason != "amount_over_limit" {
		t.Fatalf("unexpected %+v", p)
	}
	if c := count(t, s, `SELECT count(*) FROM journal_entries`); c != 0 {
		t.Fatalf("journal entries = %d", c)
	}
	if c := count(t, s, `SELECT count(*) FROM outbox WHERE payload->>'type' = 'payment.declined'`); c != 1 {
		t.Fatalf("declined outbox rows = %d", c)
	}
}

func TestValidation(t *testing.T) {
	s := newService(t)
	bad := []payments.ChargeRequest{
		{CustomerID: "c", MerchantID: "m", AmountMinor: 1000},                   // no key
		{ClientKey: "k", CustomerID: "c", MerchantID: "m", AmountMinor: 99},     // below minimum
		{ClientKey: "k", CustomerID: "c d", MerchantID: "m", AmountMinor: 1000}, // bad id
		{ClientKey: "k", CustomerID: "c", MerchantID: "m", AmountMinor: 1000, Currency: "USD"},
	}
	for i, r := range bad {
		var verr payments.ValidationError
		if _, _, err := s.Charge(context.Background(), r); !errors.As(err, &verr) {
			t.Errorf("case %d: want ValidationError, got %v", i, err)
		}
	}
}

// The deferred trigger refuses to commit an entry that does not sum to zero.
func TestDatabaseRejectsUnbalancedEntry(t *testing.T) {
	s := newService(t)
	p, _, err := s.Charge(context.Background(), req("k1", 10_000))
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	entry := uuid.New()
	if _, err := tx.Exec(ctx, `INSERT INTO journal_entries (id, payment_id) VALUES ($1, $2)`, entry, p.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO postings (entry_id, account_id, amount_minor) VALUES ($1, 'customer:c-1', -100), ($1, 'merchant:m-1', 99)`, entry); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err == nil {
		t.Fatal("unbalanced entry committed")
	}
}
