// Package app holds the start-up steps every Tally binary shares.
package app

import (
	"context"
	"github.com/Dd1235/spe_final_project/internal/faults"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Dd1235/spe_final_project/internal/buildinfo"
	"github.com/Dd1235/spe_final_project/internal/config"
	"github.com/Dd1235/spe_final_project/internal/logging"
	"github.com/Dd1235/spe_final_project/internal/store"
)

// Env is what a service gets from Setup.
type Env struct {
	Cfg     config.Config
	Version string
	Log     *slog.Logger
	Ctx     context.Context // cancelled on SIGTERM / SIGINT
	Stop    context.CancelFunc
}

// Setup reads config, builds the logger and wires shutdown signals.
func Setup(service string) Env {
	cfg := config.Load()
	ver := buildinfo.AppVersion()
	log := logging.New(service, ver, cfg.PodName)
	slog.SetDefault(log)
	if f := faults.Active(); len(f) > 0 {
		log.Warn("seeded faults compiled in", "faults", f)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	return Env{Cfg: cfg, Version: ver, Log: log, Ctx: ctx, Stop: stop}
}

// Fatal logs and exits.
func (e Env) Fatal(msg string, err error) {
	e.Log.Error(msg, "err", err)
	os.Exit(1)
}

// OpenDB opens the pool and waits up to two minutes for the database.
func (e Env) OpenDB(maxConns int32) *pgxpool.Pool {
	pool, err := store.Open(e.Ctx, e.Cfg.DatabaseURL, e.Cfg.DBCredsFile, store.Options{MaxConns: maxConns})
	if err != nil {
		e.Fatal("open database", err)
	}
	wctx, cancel := context.WithTimeout(e.Ctx, 2*time.Minute)
	defer cancel()
	if err := store.WaitReady(wctx, pool); err != nil {
		e.Fatal("database not reachable", err)
	}
	return pool
}

// EnsureTopic creates the events topic if it does not exist yet.
func (e Env) EnsureTopic(cl *kgo.Client, partitions int32) {
	adm := kadm.NewClient(cl)
	for attempt := 1; ; attempt++ {
		ctx, cancel := context.WithTimeout(e.Ctx, 10*time.Second)
		resp, err := adm.CreateTopic(ctx, partitions, 1, nil, e.Cfg.KafkaTopic)
		cancel()
		if err == nil && resp.Err == nil {
			return
		}
		if err == nil {
			err = resp.Err
		}
		if isExists(err) {
			return
		}
		if e.Ctx.Err() != nil || attempt >= 30 {
			e.Fatal("create kafka topic", err)
		}
		e.Log.Warn("kafka not ready, retrying", "err", err, "attempt", attempt)
		time.Sleep(2 * time.Second)
	}
}
