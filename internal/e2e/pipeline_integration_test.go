// Package e2e runs charge -> outbox -> Kafka -> projector -> reconciler against a real
// PostgreSQL and an in-memory Kafka (kfake).
package e2e

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Dd1235/spe_final_project/internal/events"
	"github.com/Dd1235/spe_final_project/internal/outbox"
	"github.com/Dd1235/spe_final_project/internal/payments"
	"github.com/Dd1235/spe_final_project/internal/projector"
	"github.com/Dd1235/spe_final_project/internal/reconciler"
	"github.com/Dd1235/spe_final_project/internal/testdb"
)

func TestOutboxToProjectorEndToEnd(t *testing.T) {
	pool := testdb.New(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))

	const topic = "payments.events"
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(3, topic))
	if err != nil {
		t.Fatal(err)
	}
	defer cluster.Close()

	svc := &payments.Service{Pool: pool, Version: "e2e"}
	var want int64
	for i := 0; i < 60; i++ {
		amount := int64(1_000 + i*137)
		p, _, err := svc.Charge(ctx, payments.ChargeRequest{ClientKey: fmt.Sprintf("k%d", i), CustomerID: "c",
			MerchantID: fmt.Sprintf("m%d", i%4), AmountMinor: amount})
		if err != nil {
			t.Fatal(err)
		}
		want += p.AmountMinor - p.FeeMinor
	}
	// One declined charge: it is published too, but must not move any balance.
	if _, _, err := svc.Charge(ctx, payments.ChargeRequest{ClientKey: "big", CustomerID: "c", MerchantID: "m0",
		AmountMinor: payments.DeclineLimitMinor + 1}); err != nil {
		t.Fatal(err)
	}

	prod, err := events.NewClient(cluster.ListenAddrs())
	if err != nil {
		t.Fatal(err)
	}
	defer prod.Close()
	relay := &outbox.Relay{Pool: pool, Client: prod, Topic: topic, Batch: 25, Interval: 50 * time.Millisecond, Log: quiet}
	total := 0
	for {
		n, err := relay.PublishBatch(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if n == 0 {
			break
		}
		total += n
	}
	if total != 61 {
		t.Fatalf("relay published %d events, want 61", total)
	}

	cons, err := events.NewClient(cluster.ListenAddrs(), kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer cons.Close()
	var recs []*kgo.Record
	for len(recs) < total {
		f := cons.PollFetches(ctx)
		if ctx.Err() != nil {
			t.Fatalf("only consumed %d records", len(recs))
		}
		recs = append(recs, f.Records()...)
	}

	proj := &projector.Projector{Pool: pool, Log: quiet}
	applied, dupes, err := proj.Apply(ctx, recs)
	if err != nil || applied != 61 || dupes != 0 {
		t.Fatalf("first apply: applied=%d dupes=%d err=%v", applied, dupes, err)
	}
	// At-least-once redelivery of the whole stream changes nothing.
	applied, dupes, err = proj.Apply(ctx, recs)
	if err != nil || applied != 0 || dupes != 61 {
		t.Fatalf("redelivery: applied=%d dupes=%d err=%v", applied, dupes, err)
	}

	var got int64
	if err := pool.QueryRow(ctx, `SELECT COALESCE(SUM(balance_minor),0) FROM merchant_balances`).Scan(&got); err != nil {
		t.Fatal(err)
	}
	if got != want {
		t.Fatalf("balances sum %d, want %d", got, want)
	}

	r := &reconciler.Reconciler{Pool: pool, Window: time.Hour, Log: quiet, Report: quiet}
	res, err := r.Check(ctx, true)
	if err != nil {
		t.Fatal(err)
	}
	for _, x := range res {
		if x.Violations != 0 {
			t.Fatalf("violation after clean run: %+v", x)
		}
	}
}
