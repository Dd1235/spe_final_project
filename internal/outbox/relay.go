// Package outbox moves committed events from the outbox table to Kafka.
package outbox

import (
	"context"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Dd1235/spe_final_project/internal/events"
)

// Relay publishes outbox rows. Delivery is at-least-once: if the process dies after Kafka
// acknowledges a batch but before the UPDATE commits, that batch is published again, and the
// projector's processed_events table absorbs the duplicates.
type Relay struct {
	Pool     *pgxpool.Pool
	Client   *kgo.Client
	Topic    string
	Batch    int
	Interval time.Duration
	Version  string
	Log      *slog.Logger
}

// Run publishes until ctx ends.
func (r *Relay) Run(ctx context.Context) error {
	stats := time.NewTicker(10 * time.Second)
	defer stats.Stop()
	var published, failures int
	for {
		n, err := r.PublishBatch(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			failures++
			r.Log.Error("outbox publish failed", "err", err)
		}
		published += n

		select {
		case <-ctx.Done():
			return nil
		case <-stats.C:
			r.logStats(ctx, published, failures)
			published, failures = 0, 0
		default:
		}
		if n == 0 || err != nil {
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(r.Interval):
			}
		}
	}
}

// PublishBatch claims up to Batch unpublished rows, publishes them and marks them published.
// SKIP LOCKED lets several relays run without double-claiming rows.
func (r *Relay) PublishBatch(ctx context.Context) (int, error) {
	tx, err := r.Pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()

	rows, err := tx.Query(ctx, `SELECT id, event_id::text, merchant_id, payload::text FROM outbox
		WHERE published_at IS NULL ORDER BY id LIMIT $1 FOR UPDATE SKIP LOCKED`, r.Batch)
	if err != nil {
		return 0, err
	}
	var ids []int64
	var records []*kgo.Record
	for rows.Next() {
		var id int64
		var eventID, merchant, payload string
		if err := rows.Scan(&id, &eventID, &merchant, &payload); err != nil {
			rows.Close()
			return 0, err
		}
		ids = append(ids, id)
		records = append(records, events.RawRecord(r.Topic, eventID, merchant, r.Version, []byte(payload)))
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, err
	}
	if len(ids) == 0 {
		return 0, nil
	}

	pctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err := r.Client.ProduceSync(pctx, records...).FirstErr(); err != nil {
		return 0, err
	}
	if _, err := tx.Exec(ctx, `UPDATE outbox SET published_at = now() WHERE id = ANY($1)`, ids); err != nil {
		return 0, err
	}
	return len(ids), tx.Commit(ctx)
}

func (r *Relay) logStats(ctx context.Context, published, failures int) {
	var pending int64
	var lagMS float64
	err := r.Pool.QueryRow(ctx, `SELECT count(*), COALESCE(EXTRACT(EPOCH FROM now() - min(created_at)) * 1000, 0)
		FROM outbox WHERE published_at IS NULL`).Scan(&pending, &lagMS)
	if err != nil && err != pgx.ErrNoRows {
		r.Log.Warn("outbox stats failed", "err", err)
		return
	}
	r.Log.Info("relay_stats", "published", published, "failures", failures, "pending", pending, "outbox_lag_ms", int64(lagMS))
}
