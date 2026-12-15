package payments

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/Dd1235/spe_final_project/internal/events"
	"github.com/Dd1235/spe_final_project/internal/faults"
	"github.com/Dd1235/spe_final_project/internal/fees"
	"github.com/Dd1235/spe_final_project/internal/ledger"
)

// DefaultAuthTTL is how long an authorization holds the money when Service.AuthTTL is zero. Card
// networks allow days; the demo uses minutes so expiries happen while you watch.
const DefaultAuthTTL = 2 * time.Minute

var (
	// ErrNotAuthorized: the payment is not an open authorization (it was a one-step charge, was
	// declined, or was already captured, voided or expired by another request).
	ErrNotAuthorized = errors.New("payment is not an open authorization")
)

func (s *Service) authTTL() time.Duration {
	if s.AuthTTL > 0 {
		return s.AuthTTL
	}
	return DefaultAuthTTL
}

// Capture settles an authorization for amount (nil captures it all). The part not captured goes
// back to the customer in the same journal entry, and the fee is charged on what was captured.
//
// key is the request's Idempotency-Key. Retrying a capture with the same key returns the stored
// result (replayed = true); a capture or void with another key after the payment left the
// authorized state gets ErrNotAuthorized.
func (s *Service) Capture(ctx context.Context, id uuid.UUID, key string, amount *int64) (Payment, bool, error) {
	return s.settle(ctx, id, key, StatusCaptured, amount)
}

// Void releases an authorization back to the customer.
func (s *Service) Void(ctx context.Context, id uuid.UUID, key string) (Payment, bool, error) {
	return s.settle(ctx, id, key, StatusVoided, nil)
}

func (s *Service) settle(ctx context.Context, id uuid.UUID, key, to string, amount *int64) (Payment, bool, error) {
	if !keyPattern.MatchString(key) {
		return Payment{}, false, ValidationError{"Idempotency-Key header is required (1-255 printable characters)"}
	}
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return Payment{}, false, err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()

	// The row lock serialises everything that can settle this payment: a retried capture, a void
	// racing it, and the expiry sweep (which skips locked rows).
	var settleKey *string
	p, err := scanPayment(tx.QueryRow(ctx, `SELECT `+paymentCols+`, settle_key FROM payments WHERE id = $1 FOR UPDATE`, id), &settleKey)
	if err != nil {
		return Payment{}, false, err
	}
	if p.Status != StatusAuthorized {
		if settleKey != nil && *settleKey == key && p.Status == to {
			if to == StatusCaptured && amount != nil && p.CapturedMinor != nil && *amount != *p.CapturedMinor {
				return Payment{}, false, ErrKeyReuse
			}
			return p, true, nil
		}
		return Payment{}, false, ErrNotAuthorized
	}

	captured := p.AmountMinor
	if amount != nil {
		captured = *amount
	}
	if to == StatusCaptured && (captured < fees.MinAmountMinor || captured > p.AmountMinor) {
		return Payment{}, false, ValidationError{fmt.Sprintf("amount_minor must be between %d and the authorized %d", fees.MinAmountMinor, p.AmountMinor)}
	}

	evt := events.PaymentEvent{
		EventID: uuid.New(), PaymentID: p.ID, CustomerID: p.CustomerID, MerchantID: p.MerchantID,
		Currency: p.Currency, AmountMinor: p.AmountMinor, AppVersion: s.Version, CreatedAt: time.Now().UTC(),
	}
	var ps []ledger.Posting
	var kind string
	switch to {
	case StatusCaptured:
		p.FeeMinor = fees.Compute(captured)
		ps = ledger.CapturePostings(p.CustomerID, p.MerchantID, p.AmountMinor, captured, p.FeeMinor)
		if faults.On("capture_drops_dust") && p.AmountMinor-captured > 0 && p.AmountMinor-captured < 100 {
			ps = captureDroppingDust(p, captured)
		}
		kind, evt.Type = "capture", events.TypeCaptured
		evt.AmountMinor, evt.FeeMinor, evt.MerchantAmountMinor = captured, p.FeeMinor, captured-p.FeeMinor
		p.CapturedMinor = &captured
	default:
		ps = ledger.ReleasePostings(p.CustomerID, p.AmountMinor)
		kind, evt.Type = "release", events.TypeVoided
	}
	p.Status, p.SettledVersion = to, s.Version

	b := &pgx.Batch{}
	b.Queue(`UPDATE payments SET status = $2, captured_minor = $3, fee_minor = $4, settle_key = $5,
		settled_version = $6, settled_at = now() WHERE id = $1`,
		p.ID, p.Status, p.CapturedMinor, p.FeeMinor, key, s.Version)
	if err := queueEntry(b, p.ID, kind, evt, ps); err != nil {
		return Payment{}, false, err
	}
	if err := tx.SendBatch(ctx, b).Close(); err != nil {
		return Payment{}, false, err
	}
	return p, false, tx.Commit(ctx)
}

// ExpireDue releases up to limit authorizations whose hold has run out, and returns how many it
// expired. Every payments-api pod runs it: FOR UPDATE SKIP LOCKED gives each pod different rows,
// and a capture holding a row's lock wins over the sweep.
func (s *Service) ExpireDue(ctx context.Context, limit int) (int, error) {
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()

	rows, err := tx.Query(ctx, `SELECT `+paymentCols+` FROM payments
		WHERE status = 'authorized' AND authorized_until < now()
		ORDER BY authorized_until LIMIT $1 FOR UPDATE SKIP LOCKED`, limit)
	if err != nil {
		return 0, err
	}
	due, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (Payment, error) { return scanPayment(r) })
	if err != nil {
		return 0, err
	}
	if len(due) == 0 {
		return 0, nil
	}
	b := &pgx.Batch{}
	for _, p := range due {
		b.Queue(`UPDATE payments SET status = 'expired', settled_version = $2, settled_at = now() WHERE id = $1`, p.ID, s.Version)
		evt := events.PaymentEvent{
			EventID: uuid.New(), Type: events.TypeExpired, PaymentID: p.ID, CustomerID: p.CustomerID,
			MerchantID: p.MerchantID, Currency: p.Currency, AmountMinor: p.AmountMinor, AppVersion: s.Version,
			CreatedAt: time.Now().UTC(),
		}
		if err := queueEntry(b, p.ID, "release", evt, ledger.ReleasePostings(p.CustomerID, p.AmountMinor)); err != nil {
			return 0, err
		}
	}
	if err := tx.SendBatch(ctx, b).Close(); err != nil {
		return 0, err
	}
	return len(due), tx.Commit(ctx)
}

// queueEntry adds a journal entry (linked to the event that projects it), its postings and the
// outbox row for the event.
func queueEntry(b *pgx.Batch, paymentID uuid.UUID, kind string, evt events.PaymentEvent, ps []ledger.Posting) error {
	if !ledger.Balanced(ps) {
		return fmt.Errorf("%s entry for payment %s does not balance", kind, paymentID)
	}
	payload, err := json.Marshal(evt)
	if err != nil {
		return err
	}
	entryID := uuid.New()
	b.Queue(`INSERT INTO journal_entries (id, payment_id, kind, event_id) VALUES ($1, $2, $3, $4)`, entryID, paymentID, kind, evt.EventID)
	queuePostings(b, entryID, ps)
	b.Queue(`INSERT INTO outbox (event_id, payment_id, merchant_id, payload) VALUES ($1, $2, $3, $4)`,
		evt.EventID, paymentID, evt.MerchantID, payload)
	return nil
}

func queuePostings(b *pgx.Batch, entryID uuid.UUID, ps []ledger.Posting) {
	for _, p := range ps {
		b.Queue(`INSERT INTO postings (entry_id, account_id, amount_minor) VALUES ($1, $2, $3)`, entryID, p.Account, p.Amount)
	}
}
