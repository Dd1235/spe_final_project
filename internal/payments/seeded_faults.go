package payments

import (
	"context"
	"math"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/Dd1235/spe_final_project/internal/fees"
	"github.com/Dd1235/spe_final_project/internal/ledger"
)

// Code paths used only by the seeded-bug benchmark (see internal/faults). Each one is how a
// reasonable engineer might have written the feature; none is reachable in a normal build.

// fee_float32: large-ticket pricing with the rate held as a float32 "config" value.
const largeTicketMinor = 100_000

var largeTicketRate float32 = 0.029

func largeTicketFee(amount int64) int64 {
	if amount >= largeTicketMinor {
		return int64(math.Round(float64(amount)*float64(largeTicketRate))) + fees.FixedMinor
	}
	return fees.Compute(amount)
}

// aml_missing_table: a new AML screen for approved charges above Rs 4,000 that reads a table whose migration was
// never shipped. Every large charge on this build fails with a 500.
const amlThresholdMinor = 400_000

func amlScreen(ctx context.Context, tx pgx.Tx, customer string) error {
	var hits int
	return tx.QueryRow(ctx, `SELECT count(*) FROM aml_screenings WHERE customer_id = $1`, customer).Scan(&hits)
}

// n_plus_one: a merchant velocity check that asks for each of the last 30 minutes separately.
func velocityCheck(ctx context.Context, tx pgx.Tx, merchant string) error {
	for m := 0; m < 30; m++ {
		var n int
		if err := tx.QueryRow(ctx, `SELECT count(*) FROM payments
			WHERE created_at >= now() - make_interval(mins => $2 + 1) AND created_at < now() - make_interval(mins => $2)
			  AND merchant_id = $1`, merchant, m).Scan(&n); err != nil {
			return err
		}
	}
	return nil
}

// replay_reposts_entry: a replay "self-heals" by re-posting the journal entry.
func postEntry(ctx context.Context, tx pgx.Tx, p Payment) error {
	entryID := uuid.New()
	ps := ledger.ChargePostings(p.CustomerID, p.MerchantID, p.AmountMinor, p.FeeMinor)
	b := &pgx.Batch{}
	b.Queue(`INSERT INTO journal_entries (id, payment_id) VALUES ($1, $2)`, entryID, p.ID)
	b.Queue(`INSERT INTO postings (entry_id, account_id, amount_minor) VALUES ($1, $2, $3), ($1, $4, $5), ($1, $6, $7)`,
		entryID, ps[0].Account, ps[0].Amount, ps[1].Account, ps[1].Amount, ps[2].Account, ps[2].Amount)
	return tx.SendBatch(ctx, b).Close()
}

// capture_drops_dust: when a partial capture leaves less than Rs 1, the capture skips the release
// posting to avoid "dust" lines and moves only the captured amount out of clearing. The entry still
// balances, and a test that captures part of a round amount passes; capturing the rupee amount of
// an authorization with paise leaves those paise in clearing for good.
func captureDroppingDust(p Payment, captured int64) []ledger.Posting {
	return []ledger.Posting{
		{Account: ledger.ClearingAccount, Amount: -captured},
		{Account: ledger.MerchantPrefix + p.MerchantID, Amount: captured - p.FeeMinor},
		{Account: ledger.FeesAccount, Amount: p.FeeMinor},
	}
}
