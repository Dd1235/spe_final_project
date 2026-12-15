// Package reconciler checks the ledger invariants and reports violations per app_version.
// Its log lines are what the Jenkins canary gate reads from Elasticsearch.
package reconciler

import (
	"context"
	"log/slog"
	"sort"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Dd1235/spe_final_project/internal/fees"
)

// Global is the app_version label for invariants that cannot be attributed to one release.
const Global = "global"

// Result is one invariant for one app_version.
type Result struct {
	Invariant  string
	AppVersion string
	Violations int64
	Checked    int64
}

// Reconciler runs the checks on an interval.
type Reconciler struct {
	Pool     *pgxpool.Pool
	Window   time.Duration // I1-I4 look at payments created in this window
	Interval time.Duration
	I6Every  int // run I6 (a join over every merchant posting) every N cycles

	Version string       // the reconciler's own version
	Log     *slog.Logger // operational logs
	Report  *slog.Logger // invariant lines; carries no app_version of its own
}

// Run checks until ctx ends.
func (r *Reconciler) Run(ctx context.Context) error {
	t := time.NewTicker(r.Interval)
	defer t.Stop()
	for cycle := 0; ; cycle++ {
		withI6 := r.I6Every <= 1 || cycle%r.I6Every == 0
		start := time.Now()
		results, err := r.Check(ctx, withI6)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			r.Log.Error("reconciliation failed", "err", err)
		}
		for _, res := range results {
			lvl := slog.LevelInfo
			if res.Violations > 0 {
				lvl = slog.LevelError
			}
			r.Report.Log(ctx, lvl, "invariant_check",
				"invariant", res.Invariant, "app_version", res.AppVersion,
				"violations", res.Violations, "checked", res.Checked,
				"window_s", int(r.Window.Seconds()), "reconciler_version", r.Version)
		}
		if err == nil {
			r.Log.Info("reconciliation_done", "results", len(results), "duration_ms", time.Since(start).Milliseconds(), "with_i6", withI6)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
	}
}

// Check runs every invariant inside one repeatable-read snapshot, so the checks agree with
// each other even while writes continue.
func (r *Reconciler) Check(ctx context.Context, withI6 bool) ([]Result, error) {
	tx, err := r.Pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()

	secs := r.Window.Seconds()
	var out []Result
	add := func(inv string, rows []Result) {
		for i := range rows {
			rows[i].Invariant = inv
		}
		out = append(out, rows...)
	}
	query := func(inv, sql string) error {
		rows, err := perVersion(ctx, tx, sql, secs)
		if err == nil {
			add(inv, rows)
		}
		return err
	}

	// I1: every journal entry balances (per version, in window) and the whole ledger sums to zero.
	if err := query("I1", `
		SELECT p.app_version, count(*) FILTER (WHERE s.total <> 0), count(*)
		FROM payments p
		JOIN journal_entries je ON je.payment_id = p.id
		CROSS JOIN LATERAL (SELECT COALESCE(SUM(amount_minor), 0) AS total FROM postings WHERE entry_id = je.id) s
		WHERE p.created_at > now() - make_interval(secs => $1)
		GROUP BY p.app_version`); err != nil {
		return nil, err
	}
	var sum, n int64
	if err := tx.QueryRow(ctx, `SELECT COALESCE(SUM(amount_minor), 0)::bigint, count(*) FROM postings`).Scan(&sum, &n); err != nil {
		return nil, err
	}
	out = append(out, Result{Invariant: "I1", AppVersion: Global, Violations: boolInt(sum != 0), Checked: n})

	// I2: every payment has exactly the entries its status implies: a charge has one charge entry,
	// a decline none, a hold one authorization entry plus one capture or one release once it is
	// settled. Corrections (compensating entries from cmd/remediate) are not counted here.
	if err := query("I2", `
		SELECT p.app_version,
		       count(*) FILTER (WHERE NOT CASE p.status
		           WHEN 'succeeded'  THEN e.ch = 1 AND e.au + e.ca + e.re = 0
		           WHEN 'declined'   THEN e.ch + e.au + e.ca + e.re = 0
		           WHEN 'authorized' THEN e.ch = 0 AND e.au = 1 AND e.ca + e.re = 0
		           WHEN 'captured'   THEN e.ch = 0 AND e.au = 1 AND e.ca = 1 AND e.re = 0
		           ELSE                   e.ch = 0 AND e.au = 1 AND e.ca = 0 AND e.re = 1 END),
		       count(*)
		FROM payments p
		CROSS JOIN LATERAL (
			SELECT count(*) FILTER (WHERE kind = 'charge') AS ch, count(*) FILTER (WHERE kind = 'authorization') AS au,
			       count(*) FILTER (WHERE kind = 'capture') AS ca, count(*) FILTER (WHERE kind = 'release') AS re
			FROM journal_entries WHERE payment_id = p.id) e
		WHERE p.created_at > now() - make_interval(secs => $1)
		GROUP BY p.app_version`); err != nil {
		return nil, err
	}

	// I3: the stored fee is what fees.Compute says, evaluated here in Go with the same function.
	i3, err := r.checkFees(ctx, tx, secs)
	if err != nil {
		return nil, err
	}
	add("I3", i3)

	// I4: no two payments that moved or hold money (a charge, a capture, an open hold) for the same
	// merchant, client key and request body. A duplicate already reversed by a correction no longer
	// counts, and neither does a duplicate hold once it is voided or has expired.
	if err := query("I4", `
		WITH recent AS (
			SELECT merchant_id, client_key, request_hash, app_version FROM payments
			WHERE status IN ('succeeded', 'captured', 'authorized') AND created_at > now() - make_interval(secs => $1)
			  AND NOT EXISTS (SELECT 1 FROM corrections c WHERE c.payment_id = payments.id AND c.kind = 'duplicate_reversal')),
		dups AS (
			SELECT merchant_id, client_key, request_hash FROM recent
			GROUP BY 1, 2, 3 HAVING count(*) > 1)
		SELECT r.app_version, count(d.client_key), count(*)
		FROM recent r LEFT JOIN dups d USING (merchant_id, client_key, request_hash)
		GROUP BY r.app_version`); err != nil {
		return nil, err
	}

	// I8: holds drain. Per release that settled them: a captured, voided or expired payment leaves
	// nothing in the clearing account (its authorization, capture or release and any correction sum
	// to zero there). Globally: no hold stays open a minute past its expiry, and the clearing
	// account holds exactly the open authorizations, so money left behind by an older release
	// keeps showing until it is released.
	if err := query("I8", `
		SELECT p.settled_version, count(*) FILTER (WHERE h.held <> 0), count(*)
		FROM payments p
		CROSS JOIN LATERAL (
			SELECT COALESCE(sum(po.amount_minor), 0) AS held
			FROM journal_entries je JOIN postings po ON po.entry_id = je.id
			WHERE je.payment_id = p.id AND po.account_id = 'clearing:holds') h
		WHERE p.status IN ('captured', 'voided', 'expired') AND p.settled_at > now() - make_interval(secs => $1)
		GROUP BY p.settled_version`); err != nil {
		return nil, err
	}
	var overdue, open, openSum, clearing int64
	if err := tx.QueryRow(ctx, `
		SELECT count(*) FILTER (WHERE authorized_until < now() - interval '60 seconds'), count(*),
		       COALESCE(sum(amount_minor), 0)::bigint
		FROM payments WHERE status = 'authorized'`).Scan(&overdue, &open, &openSum); err != nil {
		return nil, err
	}
	if err := tx.QueryRow(ctx, `SELECT COALESCE(sum(amount_minor), 0)::bigint FROM postings WHERE account_id = 'clearing:holds'`).Scan(&clearing); err != nil {
		return nil, err
	}
	out = append(out, Result{Invariant: "I8", AppVersion: Global, Violations: overdue + boolInt(clearing != openSum), Checked: open})

	// I5: nothing waits in the outbox for more than 60 seconds.
	var stuck, pending int64
	if err := tx.QueryRow(ctx, `SELECT count(*) FILTER (WHERE created_at < now() - interval '60 seconds'), count(*)
		FROM outbox WHERE published_at IS NULL`).Scan(&stuck, &pending); err != nil {
		return nil, err
	}
	out = append(out, Result{Invariant: "I5", AppVersion: Global, Violations: stuck, Checked: pending})

	// I7: end to end, every payment older than two minutes (inside the window) has reached the
	// projector. This catches events lost anywhere between the API and merchant_balances.
	var unprojected, settled int64
	if err := tx.QueryRow(ctx, `
		SELECT count(*) FILTER (WHERE NOT EXISTS (SELECT 1 FROM processed_events pe WHERE pe.payment_id = p.id)), count(*)
		FROM payments p
		WHERE p.created_at > now() - make_interval(secs => $1) AND p.created_at < now() - interval '2 minutes'`,
		secs).Scan(&unprojected, &settled); err != nil {
		return nil, err
	}
	out = append(out, Result{Invariant: "I7", AppVersion: Global, Violations: unprojected, Checked: settled})

	// I6: each merchant's projected balance equals the sum of its postings for the events the
	// projector has processed (processed_events and the balance change commit together).
	if withI6 {
		var bad, merchants int64
		if err := tx.QueryRow(ctx, `
			WITH ledger AS (
				SELECT substr(po.account_id, 10) AS merchant_id, SUM(po.amount_minor) AS total
				FROM postings po
				JOIN journal_entries je ON je.id = po.entry_id
				WHERE po.account_id LIKE 'merchant:%'
				  AND CASE WHEN je.event_id IS NULL  -- a charge: projected once its payment's event is
				           THEN EXISTS (SELECT 1 FROM processed_events pe WHERE pe.payment_id = je.payment_id)
				           ELSE EXISTS (SELECT 1 FROM processed_events pe WHERE pe.event_id = je.event_id) END
				GROUP BY 1)
			SELECT count(*) FILTER (WHERE COALESCE(l.total, 0) <> COALESCE(b.balance_minor, 0)), count(*)
			FROM ledger l FULL OUTER JOIN merchant_balances b ON b.merchant_id = l.merchant_id`).Scan(&bad, &merchants); err != nil {
			return nil, err
		}
		out = append(out, Result{Invariant: "I6", AppVersion: Global, Violations: bad, Checked: merchants})
	}

	sort.SliceStable(out, func(i, j int) bool { return out[i].Invariant < out[j].Invariant })
	return out, nil
}

func (r *Reconciler) checkFees(ctx context.Context, tx pgx.Tx, secs float64) ([]Result, error) {
	// The fee charged is the stored fee plus any fee adjustment; reversed duplicates are skipped
	// (their whole charge, fee included, was undone).
	// A charge is attributed to the release that wrote it; a capture, which is where the fee is
	// computed, to the release that captured it. Holds that were not captured carry no fee.
	rows, err := tx.Query(ctx, `SELECT CASE WHEN p.status = 'captured' THEN p.settled_version ELSE p.app_version END,
			CASE WHEN p.status IN ('succeeded', 'captured') THEN COALESCE(p.captured_minor, p.amount_minor) ELSE 0 END,
			p.fee_minor + COALESCE((SELECT sum(fee_delta_minor) FROM corrections c WHERE c.payment_id = p.id), 0),
			count(*)
		FROM payments p
		WHERE p.status <> 'declined' AND COALESCE(p.settled_at, p.created_at) > now() - make_interval(secs => $1)
		  AND NOT EXISTS (SELECT 1 FROM corrections c WHERE c.payment_id = p.id AND c.kind = 'duplicate_reversal')
		GROUP BY 1, 2, 3`, secs)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	byVersion := map[string]*Result{}
	for rows.Next() {
		var v string
		var amount, fee, n int64
		if err := rows.Scan(&v, &amount, &fee, &n); err != nil {
			return nil, err
		}
		res := byVersion[v]
		if res == nil {
			res = &Result{AppVersion: v}
			byVersion[v] = res
		}
		res.Checked += n
		want := int64(0)
		if amount > 0 {
			want = fees.Compute(amount)
		}
		if fee != want {
			res.Violations += n
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	out := make([]Result, 0, len(byVersion))
	for _, r := range byVersion {
		out = append(out, *r)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].AppVersion < out[j].AppVersion })
	return out, nil
}

func perVersion(ctx context.Context, tx pgx.Tx, sql string, args ...any) ([]Result, error) {
	rows, err := tx.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (Result, error) {
		var r Result
		err := row.Scan(&r.AppVersion, &r.Violations, &r.Checked)
		return r, err
	})
}

func boolInt(b bool) int64 {
	if b {
		return 1
	}
	return 0
}
