// Command balance-projector consumes payment events and maintains merchant balances.
package main

import (
	"context"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Dd1235/spe_final_project/internal/app"
	"github.com/Dd1235/spe_final_project/internal/events"
	"github.com/Dd1235/spe_final_project/internal/opsserver"
	"github.com/Dd1235/spe_final_project/internal/projector"
)

func main() {
	env := app.Setup("balance-projector")
	defer env.Stop()
	cfg := env.Cfg

	pool := env.OpenDB(4)
	defer pool.Close()

	admin, err := events.NewClient(cfg.KafkaBrokers)
	if err != nil {
		env.Fatal("kafka client", err)
	}
	env.EnsureTopic(admin, 3)
	admin.Close()

	cl, err := events.NewClient(cfg.KafkaBrokers,
		kgo.ConsumerGroup(cfg.KafkaGroup),
		kgo.ConsumeTopics(cfg.KafkaTopic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
	)
	if err != nil {
		env.Fatal("kafka consumer", err)
	}
	defer cl.Close() // leaves the group so partitions move to another replica at once

	go opsserver.Serve(env.Ctx, cfg.OpsAddr, func(ctx context.Context) error { return pool.Ping(ctx) }, env.Log)

	p := &projector.Projector{Pool: pool, Client: cl, Log: env.Log}
	env.Log.Info("projector started", "topic", cfg.KafkaTopic, "group", cfg.KafkaGroup)
	if err := p.Run(env.Ctx); err != nil {
		env.Fatal("projector", err)
	}
	env.Log.Info("projector stopped")
}
