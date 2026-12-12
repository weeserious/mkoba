// mkoba: a small wallet service. One binary, several roles:
//
//	mkoba migrate     apply database migrations and exit
//	mkoba api         HTTP API: accounts, deposits, transfers
//	mkoba relay       ships the outbox to Kafka
//	mkoba projector   builds the activity feed from Kafka
//	mkoba loadtest    hammers the API, then checks the books
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/weeserious/mkoba/internal/api"
	"github.com/weeserious/mkoba/internal/db"
	"github.com/weeserious/mkoba/internal/events"
	"github.com/weeserious/mkoba/internal/ledger"
	"github.com/weeserious/mkoba/internal/loadtest"
	"github.com/weeserious/mkoba/internal/projector"
	"github.com/weeserious/mkoba/internal/relay"
	"github.com/weeserious/mkoba/internal/telemetry"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: mkoba migrate|api|relay|projector|loadtest|agent|agent-eval")
		os.Exit(2)
	}
	role := os.Args[1]
	log = log.With("role", role)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	var err error
	switch role {
	case "migrate":
		err = migrate(ctx, log)
	case "api":
		err = runAPI(ctx, log)
	case "relay":
		err = runRelay(ctx, log)
	case "projector":
		err = runProjector(ctx, log)
	case "loadtest":
		err = loadtest.Main(ctx, os.Args[2:])
	case "agent":
		err = runAgent(ctx, os.Args[2:])
	case "agent-eval":
		err = runAgentEval(ctx, os.Args[2:])
	default:
		err = fmt.Errorf("unknown role %q", role)
	}
	if err != nil {
		log.Error("exiting", "err", err)
		os.Exit(1)
	}
}

// maxDeposit reads MAX_DEPOSIT (cents). Unset or invalid means no cap.
func maxDeposit() int64 {
	n, _ := strconv.ParseInt(os.Getenv("MAX_DEPOSIT"), 10, 64)
	return max(n, 0)
}

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func migrate(ctx context.Context, log *slog.Logger) error {
	pool, err := db.Open(ctx, env("DATABASE_URL", "postgres://mkoba:mkoba@localhost:5432/mkoba"))
	if err != nil {
		return err
	}
	defer pool.Close()
	applied, err := db.Migrate(ctx, pool)
	log.Info("migrations", "applied", applied)
	return err
}

func runAPI(ctx context.Context, log *slog.Logger) error {
	shutdownTracing, err := telemetry.Setup(ctx, "mkoba-api")
	if err != nil {
		return err
	}
	defer shutdownTracing(context.WithoutCancel(ctx))

	pool, err := db.Open(ctx, env("DATABASE_URL", "postgres://mkoba:mkoba@localhost:5432/mkoba"))
	if err != nil {
		return err
	}
	defer pool.Close()

	app := &api.Server{Ledger: ledger.New(pool), Pool: pool, Log: log, MaxDeposit: maxDeposit()}
	srv := &http.Server{
		Addr:              env("ADDR", ":8080"),
		Handler:           app.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      15 * time.Second,
	}
	return serve(ctx, log, srv)
}

func kafkaSeeds() []string { return strings.Split(env("KAFKA_BROKERS", "localhost:9092"), ",") }

func runRelay(ctx context.Context, log *slog.Logger) error {
	shutdownTracing, err := telemetry.Setup(ctx, "mkoba-relay")
	if err != nil {
		return err
	}
	defer shutdownTracing(context.WithoutCancel(ctx))

	pool, err := db.Open(ctx, env("DATABASE_URL", "postgres://mkoba:mkoba@localhost:5432/mkoba"))
	if err != nil {
		return err
	}
	defer pool.Close()

	// Idempotent producer (franz-go's default) with acks from all in-sync
	// replicas: a retry after a timeout can't write the record twice.
	kc, err := kgo.NewClient(kgo.SeedBrokers(kafkaSeeds()...), kgo.RequiredAcks(kgo.AllISRAcks()))
	if err != nil {
		return err
	}
	defer kc.Close()
	if err := ensureTopic(ctx, kc, log); err != nil {
		return err
	}

	go metricsServer(ctx, log)
	r := &relay.Relay{Pool: pool, Kafka: kc, Log: log, BatchSize: 200, Poll: time.Second}
	log.Info("relay running")
	return r.Run(ctx)
}

func runProjector(ctx context.Context, log *slog.Logger) error {
	shutdownTracing, err := telemetry.Setup(ctx, "mkoba-projector")
	if err != nil {
		return err
	}
	defer shutdownTracing(context.WithoutCancel(ctx))

	pool, err := db.Open(ctx, env("DATABASE_URL", "postgres://mkoba:mkoba@localhost:5432/mkoba"))
	if err != nil {
		return err
	}
	defer pool.Close()

	kc, err := kgo.NewClient(
		kgo.SeedBrokers(kafkaSeeds()...),
		kgo.ConsumerGroup("mkoba-projector"),
		kgo.ConsumeTopics(events.TopicTransfers),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),    // offsets are committed after the database commit
		kgo.BlockRebalanceOnPoll(), // and a rebalance can't land in between
		// A crashed projector is noticed in 10s rather than the default 45s.
		kgo.SessionTimeout(10*time.Second),
	)
	if err != nil {
		return err
	}
	defer kc.Close()

	go metricsServer(ctx, log)
	p := &projector.Projector{Pool: pool, Kafka: kc, Log: log}
	log.Info("projector running")
	return p.Run(ctx)
}

func ensureTopic(ctx context.Context, kc *kgo.Client, log *slog.Logger) error {
	adm := kadm.NewClient(kc)
	for attempt := 0; ; attempt++ {
		_, err := adm.CreateTopic(ctx, 6, -1, nil, events.TopicTransfers)
		// On every start after the first, the topic is already there.
		if err == nil || errors.Is(err, kerr.TopicAlreadyExists) {
			return nil
		}
		if attempt == 30 || ctx.Err() != nil {
			return err
		}
		log.Info("waiting for kafka", "err", err)
		time.Sleep(2 * time.Second)
	}
}

// metricsServer exposes /metrics for the background roles.
func metricsServer(ctx context.Context, log *slog.Logger) {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.Handler())
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { w.Write([]byte("ok\n")) })
	_ = serve(ctx, log, &http.Server{Addr: env("METRICS_ADDR", ":9090"), Handler: mux, ReadHeaderTimeout: 5 * time.Second})
}

func serve(ctx context.Context, log *slog.Logger, srv *http.Server) error {
	errc := make(chan error, 1)
	go func() {
		log.Info("listening", "addr", srv.Addr)
		errc <- srv.ListenAndServe()
	}()
	select {
	case err := <-errc:
		if !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	case <-ctx.Done():
	}
	sctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return srv.Shutdown(sctx)
}
