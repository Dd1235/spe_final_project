// Command payments-api serves the payments HTTP API and status page.
package main

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/Dd1235/spe_final_project/internal/app"
	"github.com/Dd1235/spe_final_project/internal/events"
	"github.com/Dd1235/spe_final_project/internal/httpapi"
	"github.com/Dd1235/spe_final_project/internal/payments"
)

func main() {
	env := app.Setup("payments-api")
	defer env.Stop()
	cfg := env.Cfg

	pool := env.OpenDB(20)
	defer pool.Close()

	svc := &payments.Service{Pool: pool, Version: env.Version, Instance: cfg.PodName, AuthTTL: cfg.AuthTTL, AblateIdempotency: cfg.AblateIdempotency}
	if cfg.AblateOutbox {
		cl, err := events.NewClient(cfg.KafkaBrokers)
		if err != nil {
			env.Fatal("kafka client", err)
		}
		defer cl.Close()
		svc.DirectPublisher = &events.Producer{Client: cl, Topic: cfg.KafkaTopic}
		env.Log.Warn("ABLATION: outbox disabled, publishing directly to Kafka after commit")
	}
	if cfg.AblateIdempotency {
		env.Log.Warn("ABLATION: idempotency disabled, every request gets a fresh key")
	}

	api := &httpapi.Server{Svc: svc, Log: env.Log, Version: env.Version, Pod: cfg.PodName}
	srv := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           api.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       30 * time.Second,
	}
	go func() {
		env.Log.Info("listening", "addr", cfg.HTTPAddr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			env.Fatal("http server", err)
		}
	}()

	// Expiry sweep: every pod runs it; SKIP LOCKED hands each pod different holds.
	go func() {
		t := time.NewTicker(5 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-env.Ctx.Done():
				return
			case <-t.C:
			}
			for {
				n, err := svc.ExpireDue(env.Ctx, 200)
				if err != nil {
					if env.Ctx.Err() == nil {
						env.Log.Warn("expiry sweep failed", "err", err)
					}
					break
				}
				if n > 0 {
					env.Log.Info("holds_expired", "count", n)
				}
				if n < 200 {
					break
				}
			}
		}
	}()

	// Heartbeat: Kibana counts distinct pods per interval from these lines (HPA panel).
	go func() {
		t := time.NewTicker(10 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-env.Ctx.Done():
				return
			case <-t.C:
				env.Log.Info("heartbeat", "inflight", api.Inflight(), "db_conns", pool.Stat().TotalConns())
			}
		}
	}()

	<-env.Ctx.Done()
	if cfg.AblateGracefulShutdown {
		env.Log.Warn("ABLATION: SIGTERM received, closing immediately without draining", "inflight", api.Inflight())
		_ = srv.Close()
		return
	}
	// Kubernetes has already run preStop (sleep) so endpoints have mostly moved away; fail
	// readiness for anything still routing here, then let in-flight requests finish.
	api.SetDraining()
	env.Log.Info("shutdown started", "inflight", api.Inflight())
	ctx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownGrace)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		env.Log.Error("shutdown did not finish in time", "err", err, "inflight", api.Inflight())
		return
	}
	env.Log.Info("shutdown complete")
}
