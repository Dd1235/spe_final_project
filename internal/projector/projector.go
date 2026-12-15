// Package projector maintains merchant_balances from payment events.
package projector

import (
	"context"
	"encoding/json"
	"log/slog"
	"sort"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Dd1235/spe_final_project/internal/events"
	"github.com/Dd1235/spe_final_project/internal/faults"
)

// Projector consumes payments.events. Kafka delivery is at-least-once; the processed_events
// insert and the balance update share a transaction, so each event changes a balance exactly once.
type Projector struct {
	Pool   *pgxpool.Pool
	Client *kgo.Client // must be created with kgo.DisableAutoCommit and kgo.BlockRebalanceOnPoll
	Log    *slog.Logger
}

// Run consumes until ctx ends. Offsets are committed only after the database transaction
// commits, so a crash replays records rather than skipping them.
func (p *Projector) Run(ctx context.Context) error {
	stats := time.NewTicker(10 * time.Second)
	defer stats.Stop()
	var applied, dupes int
	for {
		fetches := p.Client.PollRecords(ctx, 500)
		if fetches.IsClientClosed() || ctx.Err() != nil {
			return nil
		}
		fetches.EachError(func(t string, part int32, err error) {
			p.Log.Error("fetch error", "topic", t, "partition", part, "err", err)
		})
		recs := fetches.Records()
		if len(recs) > 0 {
			for {
				a, d, err := p.Apply(ctx, recs)
				if err == nil {
					applied += a
					dupes += d
					break
				}
				if ctx.Err() != nil {
					p.Client.AllowRebalance()
					return nil
				}
				p.Log.Error("apply failed, retrying", "err", err, "records", len(recs))
				time.Sleep(time.Second)
			}
			if err := p.Client.CommitRecords(ctx, recs...); err != nil {
				p.Log.Warn("offset commit failed (records will be redelivered and deduplicated)", "err", err)
			}
		}
		p.Client.AllowRebalance()

		select {
		case <-stats.C:
			p.Log.Info("projector_stats", "applied", applied, "duplicates_skipped", dupes)
			applied, dupes = 0, 0
		default:
		}
	}
}

// Apply projects a batch in one transaction and returns how many events were applied and how
// many were duplicates.
func (p *Projector) Apply(ctx context.Context, recs []*kgo.Record) (applied, dupes int, err error) {
	evts := make([]events.PaymentEvent, 0, len(recs))
	for _, r := range recs {
		var e events.PaymentEvent
		if err := json.Unmarshal(r.Value, &e); err != nil {
			p.Log.Error("skipping undecodable event", "err", err, "offset", r.Offset, "partition", r.Partition)
			continue
		}
		evts = append(evts, e)
	}
	// Same lock order in every transaction.
	sort.SliceStable(evts, func(i, j int) bool { return evts[i].MerchantID < evts[j].MerchantID })

	tx, err := p.Pool.Begin(ctx)
	if err != nil {
		return 0, 0, err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()

	// One statement per event: the balance insert reads the dedupe insert's RETURNING rows, so
	// it only adds when this event_id was new.
	// An event changes the balance by whatever merchant delta it carries, whatever its type. A
	// projector that credited only the types it knew would, during a canary of a release that adds a
	// new money-moving event, mark that event processed without crediting it, and the dedupe table
	// would then stop the corrected projector from ever applying it.
	b := &pgx.Batch{}
	for _, e := range evts {
		b.Queue(`WITH fresh AS (
				INSERT INTO processed_events (event_id, payment_id) VALUES ($1, $2)
				ON CONFLICT (event_id) DO NOTHING RETURNING event_id),
			credit AS (
				INSERT INTO merchant_balances (merchant_id, balance_minor)
				SELECT $3, $4 WHERE $5 AND (EXISTS (SELECT 1 FROM fresh) OR $6)
				ON CONFLICT (merchant_id) DO UPDATE
				SET balance_minor = merchant_balances.balance_minor + EXCLUDED.balance_minor, updated_at = now()
				RETURNING 1)
			SELECT EXISTS (SELECT 1 FROM fresh)`,
			e.EventID, e.PaymentID, e.MerchantID, e.MerchantAmountMinor, e.MerchantAmountMinor != 0, faults.On("projector_no_dedupe"))
	}
	br := tx.SendBatch(ctx, b)
	for range evts {
		var fresh bool
		if err := br.QueryRow().Scan(&fresh); err != nil {
			_ = br.Close()
			return 0, 0, err
		}
		if fresh {
			applied++
		} else {
			dupes++
		}
	}
	if err := br.Close(); err != nil {
		return 0, 0, err
	}
	return applied, dupes, tx.Commit(ctx)
}
