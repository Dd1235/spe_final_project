// Command reconciler checks ledger invariants every RECON_INTERVAL and logs one line per
// invariant per app_version.
package main

import (
	"context"

	"github.com/Dd1235/spe_final_project/internal/app"
	"github.com/Dd1235/spe_final_project/internal/logging"
	"github.com/Dd1235/spe_final_project/internal/opsserver"
	"github.com/Dd1235/spe_final_project/internal/reconciler"
)

func main() {
	env := app.Setup("reconciler")
	defer env.Stop()
	cfg := env.Cfg

	pool := env.OpenDB(2)
	defer pool.Close()

	go opsserver.Serve(env.Ctx, cfg.OpsAddr, func(ctx context.Context) error { return pool.Ping(ctx) }, env.Log)

	r := &reconciler.Reconciler{
		Pool: pool, Window: cfg.ReconWindow, Interval: cfg.ReconInterval, I6Every: cfg.ReconI6Every,
		Version: env.Version, Log: env.Log, Report: logging.NewUnversioned("reconciler", cfg.PodName),
	}
	env.Log.Info("reconciler started", "interval", cfg.ReconInterval.String(), "window", cfg.ReconWindow.String())
	if err := r.Run(env.Ctx); err != nil {
		env.Fatal("reconciler", err)
	}
}
