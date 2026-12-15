// Package config reads service configuration from environment variables.
package config

import (
	"os"
	"strconv"
	"strings"
	"time"
)

// Config holds the settings shared by all Tally services. Each service reads only what it needs.
type Config struct {
	// DatabaseURL is a libpq/pgx URL. In Kubernetes it carries no user or password: those come
	// from DBCredsFile, which Vault Agent renders and rotates.
	DatabaseURL string
	DBCredsFile string

	KafkaBrokers []string
	KafkaTopic   string
	KafkaGroup   string

	HTTPAddr string // public API (payments-api)
	OpsAddr  string // /healthz and /readyz for worker services

	PodName string

	ReconInterval time.Duration
	ReconWindow   time.Duration
	ReconI6Every  int // run the (heavier) balance projection check every N cycles

	RelayBatch    int
	RelayInterval time.Duration

	ShutdownGrace time.Duration

	// AuthTTL is how long an authorization holds the customer's money before it expires.
	AuthTTL time.Duration

	// Ablation switches used only by the experiments in results/ (never on in a normal deploy).
	AblateGracefulShutdown bool // exit immediately on SIGTERM
	AblateIdempotency      bool // every request gets a fresh idempotency key
	AblateOutbox           bool // publish to Kafka directly after commit instead of through the outbox
}

// Load reads the environment.
func Load() Config {
	return Config{
		DatabaseURL:            env("DATABASE_URL", "postgres://tally:tally@localhost:5432/tally?sslmode=disable"),
		DBCredsFile:            os.Getenv("DB_CREDS_FILE"),
		KafkaBrokers:           strings.Split(env("KAFKA_BROKERS", "localhost:9092"), ","),
		KafkaTopic:             env("KAFKA_TOPIC", "payments.events"),
		KafkaGroup:             env("KAFKA_GROUP", "balance-projector"),
		HTTPAddr:               env("HTTP_ADDR", ":8080"),
		OpsAddr:                env("OPS_ADDR", ":8081"),
		PodName:                env("POD_NAME", hostname()),
		ReconInterval:          dur("RECON_INTERVAL", 10*time.Second),
		ReconWindow:            dur("RECON_WINDOW", 10*time.Minute),
		ReconI6Every:           num("RECON_I6_EVERY", 3),
		RelayBatch:             num("RELAY_BATCH", 500),
		RelayInterval:          dur("RELAY_INTERVAL", 200*time.Millisecond),
		ShutdownGrace:          dur("SHUTDOWN_GRACE", 20*time.Second),
		AuthTTL:                dur("AUTH_TTL", 2*time.Minute),
		AblateGracefulShutdown: flag("ABLATE_GRACEFUL_SHUTDOWN"),
		AblateIdempotency:      flag("ABLATE_IDEMPOTENCY"),
		AblateOutbox:           flag("ABLATE_OUTBOX"),
	}
}

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func dur(k string, def time.Duration) time.Duration {
	if d, err := time.ParseDuration(os.Getenv(k)); err == nil {
		return d
	}
	return def
}

func num(k string, def int) int {
	if n, err := strconv.Atoi(os.Getenv(k)); err == nil {
		return n
	}
	return def
}

func flag(k string) bool {
	b, _ := strconv.ParseBool(os.Getenv(k))
	return b
}

func hostname() string {
	h, _ := os.Hostname()
	return h
}
