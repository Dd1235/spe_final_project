// Package payments implements charges and two-step payments (authorize, then capture, void or
// expire): idempotent, double-entry, and published through a transactional outbox.
package payments

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Dd1235/spe_final_project/internal/events"
	"github.com/Dd1235/spe_final_project/internal/faults"
	"github.com/Dd1235/spe_final_project/internal/fees"
	"github.com/Dd1235/spe_final_project/internal/idempotency"
	"github.com/Dd1235/spe_final_project/internal/ledger"
)

const (
	StatusSucceeded  = "succeeded"
	StatusDeclined   = "declined"
	StatusAuthorized = "authorized" // money held in the clearing account
	StatusCaptured   = "captured"
	StatusVoided     = "voided"
	StatusExpired    = "expired"

	// DeclineLimitMinor: charges above Rs 50,000 are declined (a stand-in for a risk rule).
	DeclineLimitMinor = 5_000_000
)

var (
	// ErrKeyReuse: the idempotency key was already used with a different request body.
	ErrKeyReuse = errors.New("idempotency key reused with a different request")
	// ErrNotFound: no such payment.
	ErrNotFound = errors.New("payment not found")

	idPattern  = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)
	keyPattern = regexp.MustCompile(`^[\x21-\x7e]{1,255}$`)
)

// ValidationError is a client error (HTTP 400).
type ValidationError struct{ Msg string }

func (e ValidationError) Error() string { return e.Msg }

// ChargeRequest is a request to move AmountMinor from CustomerID to MerchantID.
type ChargeRequest struct {
	ClientKey   string
	CustomerID  string `json:"customer_id"`
	MerchantID  string `json:"merchant_id"`
	AmountMinor int64  `json:"amount_minor"`
	Currency    string `json:"currency"`
	// Capture false authorizes only: the money is held until a capture, a void or the expiry.
	// Absent or true charges in one step.
	Capture *bool `json:"capture,omitempty"`
}

// Deferred reports whether the request authorizes now and captures later.
func (r ChargeRequest) Deferred() bool { return r.Capture != nil && !*r.Capture }

// Validate normalises and checks the request.
func (r *ChargeRequest) Validate() error {
	if r.Currency == "" {
		r.Currency = "INR"
	}
	switch {
	case !keyPattern.MatchString(r.ClientKey):
		return ValidationError{"Idempotency-Key header is required (1-255 printable characters)"}
	case !idPattern.MatchString(r.CustomerID):
		return ValidationError{"customer_id must be 1-64 characters of [A-Za-z0-9_-]"}
	case !idPattern.MatchString(r.MerchantID):
		return ValidationError{"merchant_id must be 1-64 characters of [A-Za-z0-9_-]"}
	case r.Currency != "INR":
		return ValidationError{"only INR is supported"}
	case r.AmountMinor < fees.MinAmountMinor || r.AmountMinor > fees.MaxAmountMinor:
		return ValidationError{fmt.Sprintf("amount_minor must be between %d and %d", fees.MinAmountMinor, fees.MaxAmountMinor)}
	}
	return nil
}

// Payment is a stored charge.
type Payment struct {
	ID            uuid.UUID `json:"id"`
	CustomerID    string    `json:"customer_id"`
	MerchantID    string    `json:"merchant_id"`
	Currency      string    `json:"currency"`
	AmountMinor   int64     `json:"amount_minor"`
	FeeMinor      int64     `json:"fee_minor"`
	Status        string    `json:"status"`
	DeclineReason string    `json:"decline_reason,omitempty"`
	AppVersion    string    `json:"app_version"`
	CreatedAt     time.Time `json:"created_at"`

	// Two-step payments only.
	CapturedMinor   *int64     `json:"captured_minor,omitempty"`
	AuthorizedUntil *time.Time `json:"authorized_until,omitempty"`
	SettledVersion  string     `json:"settled_version,omitempty"` // release that captured, voided or expired it
}

// Publisher sends an event straight to Kafka (outbox ablation only).
type Publisher interface {
	Publish(ctx context.Context, e events.PaymentEvent) error
}

// Service runs charges against PostgreSQL.
type Service struct {
	Pool     *pgxpool.Pool
	Version  string
	Instance string // pod name; only the seeded idem_per_instance fault uses it

	AuthTTL time.Duration // how long an authorization holds the money; DefaultAuthTTL if zero

	// Ablations for experiments; all false in normal operation.
	AblateIdempotency bool
	DirectPublisher   Publisher // non-nil => skip the outbox and publish after commit
}

func decide(r ChargeRequest) (status, reason string) {
	switch {
	case r.AmountMinor > DeclineLimitMinor:
		return StatusDeclined, "amount_over_limit"
	case len(r.CustomerID) > 8 && r.CustomerID[:8] == "blocked-":
		return StatusDeclined, "customer_blocked"
	}
	return StatusSucceeded, ""
}

// Charge creates a payment, or returns the stored one if this idempotency key was seen before
// with the same request (replayed = true). Payment, journal entry, postings and outbox row are
// written in one transaction, so a crash at any point leaves either all of them or none.
func (s *Service) Charge(ctx context.Context, req ChargeRequest) (p Payment, replayed bool, err error) {
	if err := req.Validate(); err != nil {
		return Payment{}, false, err
	}
	hash := idempotency.RequestHash(req.CustomerID, req.MerchantID, req.Currency, req.AmountMinor)
	if req.Deferred() {
		hash = idempotency.AuthorizationHash(req.CustomerID, req.MerchantID, req.Currency, req.AmountMinor)
	}
	key := idempotency.ScopedKey(req.MerchantID, req.ClientKey)
	if faults.On("idem_per_instance") {
		key = idempotency.ScopedKey(s.Instance+"/"+req.MerchantID, req.ClientKey)
	}
	if s.AblateIdempotency {
		key = uuid.NewString()
	}

	status, reason := decide(req)
	var fee int64
	var until *time.Time
	switch {
	case status == StatusSucceeded && req.Deferred():
		// The fee is charged on capture, on the amount captured.
		status = StatusAuthorized
		t := time.Now().Add(s.authTTL()).UTC()
		until = &t
	case status == StatusSucceeded:
		fee = fees.Compute(req.AmountMinor)
		if faults.On("fee_float32") {
			fee = largeTicketFee(req.AmountMinor)
		}
	}
	p = Payment{
		ID: uuid.New(), CustomerID: req.CustomerID, MerchantID: req.MerchantID, Currency: req.Currency,
		AmountMinor: req.AmountMinor, FeeMinor: fee, Status: status, DeclineReason: reason, AppVersion: s.Version,
		AuthorizedUntil: until,
	}

	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return Payment{}, false, err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()

	// Concurrent requests with the same key serialise on the unique index: the loser waits for
	// the winner to commit, then sees the conflict and replays the stored payment.
	err = tx.QueryRow(ctx, `
		INSERT INTO payments (id, idempotency_key, client_key, request_hash, customer_id, merchant_id,
		                      currency, amount_minor, fee_minor, status, decline_reason, app_version, authorized_until)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, NULLIF($11, ''), $12, $13)
		ON CONFLICT (idempotency_key) DO NOTHING
		RETURNING created_at`,
		p.ID, key, req.ClientKey, hash, p.CustomerID, p.MerchantID, p.Currency,
		p.AmountMinor, p.FeeMinor, p.Status, p.DeclineReason, p.AppVersion, p.AuthorizedUntil,
	).Scan(&p.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		stored, storedHash, err := s.byKey(ctx, tx, key)
		if err != nil {
			return Payment{}, false, err
		}
		if !bytes.Equal(storedHash, hash) && !faults.On("key_reuse_unchecked") {
			return Payment{}, false, ErrKeyReuse
		}
		if faults.On("replay_reposts_entry") && stored.Status == StatusSucceeded {
			if err := postEntry(ctx, tx, stored); err != nil {
				return Payment{}, false, err
			}
			if err := tx.Commit(ctx); err != nil {
				return Payment{}, false, err
			}
		}
		return stored, true, nil
	}
	if err != nil {
		return Payment{}, false, err
	}

	evt := events.PaymentEvent{
		EventID: uuid.New(), Type: events.TypeDeclined, PaymentID: p.ID, CustomerID: p.CustomerID,
		MerchantID: p.MerchantID, Currency: p.Currency, AmountMinor: p.AmountMinor, FeeMinor: p.FeeMinor,
		AppVersion: p.AppVersion, CreatedAt: p.CreatedAt,
	}

	if faults.On("aml_missing_table") && status == StatusSucceeded && p.AmountMinor > amlThresholdMinor {
		if err := amlScreen(ctx, tx, p.CustomerID); err != nil {
			return Payment{}, false, err
		}
	}
	if faults.On("n_plus_one") {
		if err := velocityCheck(ctx, tx, p.MerchantID); err != nil {
			return Payment{}, false, err
		}
	}

	b := &pgx.Batch{}
	if status == StatusAuthorized {
		entryID := uuid.New()
		b.Queue(`INSERT INTO journal_entries (id, payment_id, kind) VALUES ($1, $2, 'authorization')`, entryID, p.ID)
		queuePostings(b, entryID, ledger.AuthorizePostings(p.CustomerID, p.AmountMinor))
		evt.Type = events.TypeAuthorized
	}
	if status == StatusSucceeded || (status == StatusDeclined && faults.On("decline_posts_ledger")) {
		entryID := uuid.New()
		ps := ledger.ChargePostings(p.CustomerID, p.MerchantID, p.AmountMinor, p.FeeMinor)
		if faults.On("sign_flip") {
			ps[1].Amount = -ps[1].Amount
		}
		b.Queue(`INSERT INTO journal_entries (id, payment_id) VALUES ($1, $2)`, entryID, p.ID)
		b.Queue(`INSERT INTO postings (entry_id, account_id, amount_minor) VALUES ($1, $2, $3), ($1, $4, $5), ($1, $6, $7)`,
			entryID, ps[0].Account, ps[0].Amount, ps[1].Account, ps[1].Amount, ps[2].Account, ps[2].Amount)
		if status == StatusSucceeded {
			evt.Type = events.TypeSucceeded
			evt.MerchantAmountMinor = ps[1].Amount
		}
	}
	outboxAfterCommit := faults.On("outbox_after_commit")
	if s.DirectPublisher == nil && !outboxAfterCommit {
		payload, err := json.Marshal(evt)
		if err != nil {
			return Payment{}, false, err
		}
		b.Queue(`INSERT INTO outbox (event_id, payment_id, merchant_id, payload) VALUES ($1, $2, $3, $4)`,
			evt.EventID, p.ID, p.MerchantID, payload)
	}
	if b.Len() > 0 {
		if err := tx.SendBatch(ctx, b).Close(); err != nil {
			return Payment{}, false, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return Payment{}, false, err
	}

	if outboxAfterCommit {
		payload, err := json.Marshal(evt)
		if err != nil {
			return p, false, err
		}
		if _, err := s.Pool.Exec(ctx, `INSERT INTO outbox (event_id, payment_id, merchant_id, payload) VALUES ($1, $2, $3, $4)`,
			evt.EventID, p.ID, p.MerchantID, payload); err != nil {
			return p, false, fmt.Errorf("payment %s committed but outbox write failed: %w", p.ID, err)
		}
	}

	if s.DirectPublisher != nil {
		// Ablation: a crash between the commit above and this call loses the event for good.
		if err := s.DirectPublisher.Publish(ctx, evt); err != nil {
			return p, false, fmt.Errorf("payment %s committed but event not published: %w", p.ID, err)
		}
	}
	return p, false, nil
}

const paymentCols = `id, customer_id, merchant_id, currency, amount_minor, fee_minor, status,
	COALESCE(decline_reason, ''), app_version, created_at, captured_minor, authorized_until, COALESCE(settled_version, '')`

func scanPayment(row pgx.Row, extra ...any) (Payment, error) {
	var p Payment
	dest := append([]any{&p.ID, &p.CustomerID, &p.MerchantID, &p.Currency, &p.AmountMinor, &p.FeeMinor,
		&p.Status, &p.DeclineReason, &p.AppVersion, &p.CreatedAt, &p.CapturedMinor, &p.AuthorizedUntil, &p.SettledVersion}, extra...)
	err := row.Scan(dest...)
	if errors.Is(err, pgx.ErrNoRows) {
		return Payment{}, ErrNotFound
	}
	return p, err
}

func (s *Service) byKey(ctx context.Context, tx pgx.Tx, key string) (Payment, []byte, error) {
	var hash []byte
	p, err := scanPayment(tx.QueryRow(ctx, `SELECT `+paymentCols+`, request_hash FROM payments WHERE idempotency_key = $1`, key), &hash)
	return p, hash, err
}

// Get returns one payment.
func (s *Service) Get(ctx context.Context, id uuid.UUID) (Payment, error) {
	return scanPayment(s.Pool.QueryRow(ctx, `SELECT `+paymentCols+` FROM payments WHERE id = $1`, id))
}

// Recent returns the latest n payments.
func (s *Service) Recent(ctx context.Context, n int) ([]Payment, error) {
	rows, err := s.Pool.Query(ctx, `SELECT `+paymentCols+` FROM payments ORDER BY created_at DESC LIMIT $1`, n)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Payment
	for rows.Next() {
		p, err := scanPayment(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

// Balance is a merchant's projected balance.
type Balance struct {
	MerchantID   string    `json:"merchant_id"`
	BalanceMinor int64     `json:"balance_minor"`
	UpdatedAt    time.Time `json:"updated_at"`
}

// Balances returns up to n merchant balances, largest first.
func (s *Service) Balances(ctx context.Context, n int) ([]Balance, error) {
	rows, err := s.Pool.Query(ctx, `SELECT merchant_id, balance_minor, updated_at FROM merchant_balances
		ORDER BY balance_minor DESC, merchant_id LIMIT $1`, n)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (Balance, error) {
		var b Balance
		err := r.Scan(&b.MerchantID, &b.BalanceMinor, &b.UpdatedAt)
		return b, err
	})
}

// KeyCount is how many payments exist for one client key.
type KeyCount struct {
	Succeeded int `json:"succeeded"`
	Total     int `json:"total"`
}

// AuditKeys counts payments per client idempotency key. The load generator uses it to prove
// that every accepted charge exists exactly once.
func (s *Service) AuditKeys(ctx context.Context, keys []string) (map[string]KeyCount, error) {
	rows, err := s.Pool.Query(ctx, `SELECT client_key, count(*) FILTER (WHERE status = 'succeeded'), count(*)
		FROM payments WHERE client_key = ANY($1) GROUP BY client_key`, keys)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[string]KeyCount, len(keys))
	for rows.Next() {
		var k string
		var c KeyCount
		if err := rows.Scan(&k, &c.Succeeded, &c.Total); err != nil {
			return nil, err
		}
		out[k] = c
	}
	return out, rows.Err()
}
