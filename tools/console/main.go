// Command console is a local operator console for Tally: one browser page that shows the whole system
// (payments and their ledger entries, releases, invariants, pods, Vault leases, image signatures) and
// runs the usual demonstrations (idempotent retries, capture/void, killing a pod, starting load,
// admission tests, a pipeline run) without a terminal.
//
// It runs on the operator's laptop, listens on 127.0.0.1 only, and talks to the cluster with kubectl,
// to Elasticsearch, Jenkins and the payments API over HTTP, and to the image registry with cosign. It is
// not part of the production image (it lives under tools/, not cmd/).
//
//	scripts/console.sh            # then open http://127.0.0.1:8099
package main

import (
	"context"
	"embed"
	"errors"
	"io/fs"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"
)

//go:embed static
var static embed.FS

func main() {
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	cfg := loadConfig()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	c := newConsole(cfg, log)
	go c.portForward(ctx)

	page, err := fs.Sub(static, "static")
	if err != nil {
		log.Error("static files", "err", err)
		os.Exit(1)
	}
	srv := &http.Server{
		Addr:              cfg.Addr,
		Handler:           c.routes(http.FileServerFS(page)),
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		<-ctx.Done()
		sctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = srv.Shutdown(sctx)
	}()
	log.Info("Tally console", "url", "http://"+cfg.Addr, "context", cfg.Context, "repo", cfg.Repo)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Error("listen", "err", err)
		os.Exit(1)
	}
}

// config is read from the environment; scripts/console.sh fills in the local defaults.
type config struct {
	Addr, Context, Namespace      string
	ESURL, KibanaURL, JenkinsURL  string
	JenkinsJob                    string
	JenkinsUser, JenkinsToken     string
	APIPort                       string
	Repo, GitHubURL, DockerHubURL string
}

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func loadConfig() config {
	repo, _ := filepath.Abs(env("TALLY_REPO", "."))
	return config{
		Addr:         env("CONSOLE_ADDR", "127.0.0.1:8099"),
		Context:      env("KUBE_CONTEXT", "tally"),
		Namespace:    env("TALLY_NAMESPACE", "tally"),
		ESURL:        env("ES_URL", "http://localhost:9200"),
		KibanaURL:    env("KIBANA_URL", "http://localhost:5601"),
		JenkinsURL:   env("JENKINS_URL", "http://localhost:8080"),
		JenkinsJob:   env("JENKINS_JOB", "tally"),
		JenkinsUser:  env("JENKINS_USER", "admin"),
		JenkinsToken: os.Getenv("JENKINS_TOKEN"),
		APIPort:      env("CONSOLE_API_PORT", "18081"),
		Repo:         repo,
		GitHubURL:    env("GITHUB_URL", "https://github.com/Dd1235/spe_final_project"),
		DockerHubURL: env("DOCKERHUB_URL", "https://hub.docker.com/r/deepya123/tally"),
	}
}
