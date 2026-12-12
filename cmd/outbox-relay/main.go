// Command outbox-relay publishes committed outbox rows to Kafka.
package main

import (
	"context"

	"github.com/Dd1235/spe_final_project/internal/app"
	"github.com/Dd1235/spe_final_project/internal/events"
	"github.com/Dd1235/spe_final_project/internal/opsserver"
	"github.com/Dd1235/spe_final_project/internal/outbox"
)

func main() {
	env := app.Setup("outbox-relay")
	defer env.Stop()
	cfg := env.Cfg

	pool := env.OpenDB(4)
	defer pool.Close()
	cl, err := events.NewClient(cfg.KafkaBrokers)
	if err != nil {
		env.Fatal("kafka client", err)
	}
	defer cl.Close()
	env.EnsureTopic(cl, 3)

	go opsserver.Serve(env.Ctx, cfg.OpsAddr, func(ctx context.Context) error { return pool.Ping(ctx) }, env.Log)

	r := &outbox.Relay{Pool: pool, Client: cl, Topic: cfg.KafkaTopic, Batch: cfg.RelayBatch,
		Interval: cfg.RelayInterval, Version: env.Version, Log: env.Log}
	env.Log.Info("relay started", "topic", cfg.KafkaTopic, "batch", cfg.RelayBatch)
	if err := r.Run(env.Ctx); err != nil {
		env.Fatal("relay", err)
	}
	env.Log.Info("relay stopped")
}
