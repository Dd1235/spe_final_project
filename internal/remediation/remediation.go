// Package remediation repairs the damage a bad release did to the ledger, after the canary gate
// has rolled it back. The ledger is append-only, so nothing is edited: each wrong payment gets a
// compensating journal entry, recorded in the corrections table and published through the outbox
// so the projected merchant balances follow.
//
// Plan only reads (the dry run a person reviews); Apply posts what Plan found. Apply is idempotent:
// corrections has UNIQUE (payment_id, kind), so re-running a remediation corrects nothing twice.
//
// It handles the kinds of damage the seeded-bug benchmark showed can get past the tests and reach
// production data: a wrong fee, a duplicate charge for one idempotency key, and money a capture
// left behind in the clearing account.
package remediation

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Dd1235/spe_final_project/internal/events"
	"github.com/Dd1235/spe_final_project/internal/fees"
	"github.com/Dd1235/spe_final_project/internal/ledger"
)

const (
	KindFeeAdjustment     = "fee_adjustment"
	KindDuplicateReversal = "duplicate_reversal"
	KindHoldRelease       = "hold_release"

	// Version is the app_version stamped on correction events.
	Version = "remediation"
)

// Finding is one payment to correct.
type Finding struct {
	Kind          string     `json:"kind"`
	PaymentID     uuid.UUID  `json:"payment_id"`
	AppVersion    string     `json:"app_version"`
	CustomerID    string     `json:"customer_id"`
	MerchantID    string     `json:"merchant_id"`
	AmountMinor   int64      `json:"amount_minor"`
	StoredFee     int64      `json:"stored_fee_minor"`
	CorrectFee    int64      `json:"correct_fee_minor"`
	FeeDelta      int64      `json:"fee_delta_minor,omitempty"` // fee adjustments: added to the fee charged
	KeptPaymentID *uuid.UUID `json:"kept_payment_id,omitempty"` // duplicates: the charge that stands
	// Postings of the compensating entry; they sum to zero.
	Postings []ledger.Posting `json:"postings"`
}

// MerchantDelta is the change this correction makes to the merchant's balance.
func (f Finding) MerchantDelta() int64 {
	for _, p := range f.Postings {
		if p.Account == ledger.MerchantPrefix+f.MerchantID {
			return p.Amount
		}
	}
	return 0
}

// Report is a remediation plan, or what was applied.
type Report struct {
	BadVersion         string    `json:"bad_version"`
	PaymentsByVersion  int64     `json:"payments_by_version"`
	FeeAdjustments     int       `json:"fee_adjustments"`
	DuplicateReversals int       `json:"duplicate_reversals"`
	HoldReleases       int       `json:"hold_releases"`
	AlreadyCorrected   int64     `json:"already_corrected"`
	MerchantDeltaMinor int64     `json:"merchant_delta_minor"` // net change to merchant balances
	CustomerRefunds    int64     `json:"customer_refunds_minor"`
	Findings           []Finding `json:"findings"`
	Applied            int       `json:"applied"`
	Skipped            int       `json:"skipped"` // corrected by someone else between plan and apply
}

// Plan finds the payments the release badVersion got wrong. It only reads.
func Plan(ctx context.Context, pool *pgxpool.Pool, badVersion string) (Report, error) {
	rep := Report{BadVersion: badVersion}
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return rep, err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()

	if err := tx.QueryRow(ctx, `SELECT count(*) FROM payments WHERE app_version = $1`, badVersion).Scan(&rep.PaymentsByVersion); err != nil {
		return rep, err
	}
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM corrections WHERE bad_version = $1`, badVersion).Scan(&rep.AlreadyCorrected); err != nil {
		return rep, err
	}

	// Duplicates first: a charge that will be reversed in full needs no fee adjustment.
	// A group is every charge or capture for one merchant, client key and request body that
	// involves the bad release (a capture is undone like a charge of the captured amount). The earliest stands; the rest are reversed, whichever release
	// wrote them, because the bad release is what let them through.
	rows, err := tx.Query(ctx, `
		WITH groups AS (
			SELECT merchant_id, client_key, request_hash FROM payments
			WHERE app_version = $1 AND status IN ('succeeded', 'captured')),
		members AS (
			SELECT p.id, p.app_version, p.customer_id, p.merchant_id, COALESCE(p.captured_minor, p.amount_minor) AS amount_minor, p.fee_minor,
			       COALESCE((SELECT sum(fee_delta_minor) FROM corrections c WHERE c.payment_id = p.id), 0) AS fee_delta,
			       first_value(p.id) OVER w AS kept,
			       row_number() OVER w AS rn
			FROM payments p JOIN (SELECT DISTINCT * FROM groups) g USING (merchant_id, client_key, request_hash)
			WHERE p.status IN ('succeeded', 'captured')
			WINDOW w AS (PARTITION BY p.merchant_id, p.client_key, p.request_hash ORDER BY p.created_at, p.id))
		SELECT id, app_version, customer_id, merchant_id, amount_minor, fee_minor, fee_delta, kept FROM members m
		WHERE rn > 1 AND NOT EXISTS (
			SELECT 1 FROM corrections c WHERE c.payment_id = m.id AND c.kind = 'duplicate_reversal')
		ORDER BY id`, badVersion)
	if err != nil {
		return rep, err
	}
	reversed := map[uuid.UUID]bool{}
	for rows.Next() {
		var f Finding
		var delta int64
		var kept uuid.UUID
		if err := rows.Scan(&f.PaymentID, &f.AppVersion, &f.CustomerID, &f.MerchantID, &f.AmountMinor, &f.StoredFee, &delta, &kept); err != nil {
			rows.Close()
			return rep, err
		}
		charged := f.StoredFee + delta
		f.Kind, f.KeptPaymentID, f.CorrectFee = KindDuplicateReversal, &kept, charged
		// Undo the charge exactly as it was posted (including any earlier fee adjustment).
		f.Postings = []ledger.Posting{
			{Account: ledger.CustomerPrefix + f.CustomerID, Amount: f.AmountMinor},
			{Account: ledger.MerchantPrefix + f.MerchantID, Amount: -(f.AmountMinor - charged)},
			{Account: ledger.FeesAccount, Amount: -charged},
		}
		reversed[f.PaymentID] = true
		rep.Findings = append(rep.Findings, f)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return rep, err
	}

	// Fees: the fee charged (stored fee plus earlier adjustments) against fees.Compute. A charge
	// belongs to the release that wrote it, a capture to the release that captured it. Charges
	// reversed in full, in this plan or an earlier run, need no adjustment.
	rows, err = tx.Query(ctx, `
		SELECT p.id, p.customer_id, p.merchant_id, COALESCE(p.captured_minor, p.amount_minor), p.fee_minor,
		       COALESCE((SELECT sum(fee_delta_minor) FROM corrections c WHERE c.payment_id = p.id), 0)
		FROM payments p
		WHERE ((p.status = 'succeeded' AND p.app_version = $1) OR (p.status = 'captured' AND p.settled_version = $1))
		  AND NOT EXISTS (SELECT 1 FROM corrections c WHERE c.payment_id = p.id AND c.kind = 'duplicate_reversal')
		ORDER BY p.id`, badVersion)
	if err != nil {
		return rep, err
	}
	defer rows.Close()
	for rows.Next() {
		f := Finding{Kind: KindFeeAdjustment, AppVersion: badVersion}
		var delta int64
		if err := rows.Scan(&f.PaymentID, &f.CustomerID, &f.MerchantID, &f.AmountMinor, &f.StoredFee, &delta); err != nil {
			return rep, err
		}
		f.CorrectFee = fees.Compute(f.AmountMinor)
		d := f.CorrectFee - (f.StoredFee + delta)
		if d == 0 || reversed[f.PaymentID] {
			continue
		}
		f.FeeDelta = d
		// The merchant was credited amount - charged fee; move the difference to or from fees.
		f.Postings = []ledger.Posting{
			{Account: ledger.MerchantPrefix + f.MerchantID, Amount: -d},
			{Account: ledger.FeesAccount, Amount: d},
		}
		rep.Findings = append(rep.Findings, f)
	}
	if err := rows.Err(); err != nil {
		return rep, err
	}
	rows.Close()

	// Holds: a payment the bad release captured, voided or expired must leave nothing in the
	// clearing account. Whatever it left there goes back to the customer.
	rows, err = tx.Query(ctx, `
		SELECT p.id, p.app_version, p.customer_id, p.merchant_id, p.amount_minor, h.held
		FROM payments p
		CROSS JOIN LATERAL (
			SELECT COALESCE(sum(po.amount_minor), 0) AS held
			FROM journal_entries je JOIN postings po ON po.entry_id = je.id
			WHERE je.payment_id = p.id AND po.account_id = $2) h
		WHERE p.settled_version = $1 AND p.status IN ('captured', 'voided', 'expired') AND h.held <> 0
		  AND NOT EXISTS (SELECT 1 FROM corrections c WHERE c.payment_id = p.id AND c.kind = 'hold_release')
		ORDER BY p.id`, badVersion, ledger.ClearingAccount)
	if err != nil {
		return rep, err
	}
	defer rows.Close()
	for rows.Next() {
		f := Finding{Kind: KindHoldRelease}
		var held int64
		if err := rows.Scan(&f.PaymentID, &f.AppVersion, &f.CustomerID, &f.MerchantID, &f.AmountMinor, &held); err != nil {
			return rep, err
		}
		f.Postings = []ledger.Posting{
			{Account: ledger.ClearingAccount, Amount: -held},
			{Account: ledger.CustomerPrefix + f.CustomerID, Amount: held},
		}
		rep.Findings = append(rep.Findings, f)
	}
	if err := rows.Err(); err != nil {
		return rep, err
	}
	for _, f := range rep.Findings {
		rep.MerchantDeltaMinor += f.MerchantDelta()
		switch f.Kind {
		case KindFeeAdjustment:
			rep.FeeAdjustments++
		case KindDuplicateReversal:
			rep.DuplicateReversals++
			rep.CustomerRefunds += f.AmountMinor
		case KindHoldRelease:
			rep.HoldReleases++
			rep.CustomerRefunds += f.Postings[1].Amount
		}
	}
	return rep, nil
}

// Apply posts every finding in rep, each in its own transaction, and returns rep with Applied and
// Skipped filled in. reason is stored with each correction (who approved it, the incident id).
func Apply(ctx context.Context, pool *pgxpool.Pool, rep Report, reason string) (Report, error) {
	if reason == "" {
		return rep, errors.New("a reason is required to apply corrections")
	}
	for _, f := range rep.Findings {
		ok, err := applyOne(ctx, pool, rep.BadVersion, reason, f)
		if err != nil {
			return rep, fmt.Errorf("payment %s: %w", f.PaymentID, err)
		}
		if ok {
			rep.Applied++
		} else {
			rep.Skipped++
		}
	}
	return rep, nil
}

func applyOne(ctx context.Context, pool *pgxpool.Pool, badVersion, reason string, f Finding) (bool, error) {
	if !ledger.Balanced(f.Postings) {
		return false, errors.New("correction does not balance")
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()

	entryID, eventID := uuid.New(), uuid.New()
	b := &pgx.Batch{}
	b.Queue(`INSERT INTO journal_entries (id, payment_id, kind, event_id) VALUES ($1, $2, 'correction', $3)`, entryID, f.PaymentID, eventID)
	for _, p := range f.Postings {
		b.Queue(`INSERT INTO postings (entry_id, account_id, amount_minor) VALUES ($1, $2, $3)`, entryID, p.Account, p.Amount)
	}
	if err := tx.SendBatch(ctx, b).Close(); err != nil {
		return false, err
	}
	// The unique (payment_id, kind) decides whether this correction is new. If not, the whole
	// transaction (entry and postings included) is rolled back.
	var id uuid.UUID
	err = tx.QueryRow(ctx, `
		INSERT INTO corrections (id, payment_id, kind, entry_id, fee_delta_minor, bad_version, reason)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT (payment_id, kind) DO NOTHING RETURNING id`,
		uuid.New(), f.PaymentID, f.Kind, entryID, f.FeeDelta, badVersion, reason).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	evt := events.PaymentEvent{
		EventID: eventID, Type: events.TypeCorrected, PaymentID: f.PaymentID, CustomerID: f.CustomerID,
		MerchantID: f.MerchantID, Currency: "INR", AmountMinor: f.AmountMinor, FeeMinor: f.CorrectFee,
		MerchantAmountMinor: f.MerchantDelta(), AppVersion: Version, CreatedAt: time.Now().UTC(),
	}
	payload, err := json.Marshal(evt)
	if err != nil {
		return false, err
	}
	if _, err := tx.Exec(ctx, `INSERT INTO outbox (event_id, payment_id, merchant_id, payload) VALUES ($1, $2, $3, $4)`,
		eventID, f.PaymentID, f.MerchantID, payload); err != nil {
		return false, err
	}
	return true, tx.Commit(ctx)
}
