// Command migrate applies the embedded SQL migrations and exits. It runs as a Kubernetes Job
// before every rollout (and as a one-shot service in docker compose).
package main

import (
	"time"

	"github.com/Dd1235/spe_final_project/internal/app"
	"github.com/Dd1235/spe_final_project/internal/store"
	"github.com/Dd1235/spe_final_project/migrations"
)

func main() {
	env := app.Setup("migrate")
	defer env.Stop()
	pool := env.OpenDB(1)
	defer pool.Close()
	start := time.Now()
	applied, err := store.Migrate(env.Ctx, pool, migrations.FS)
	if err != nil {
		env.Fatal("migrate", err)
	}
	env.Log.Info("migrations complete", "migrations", applied, "count", len(applied),
		"duration_ms", time.Since(start).Milliseconds())
}
