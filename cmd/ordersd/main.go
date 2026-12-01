// Command ordersd owns orders and runs the saga orchestrator that reserves stock and takes payment for each of them.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Nguyenngoctruong274/go-saga-orders/internal/config"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/httpapi"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/kafka"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/message"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/metrics"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/orchestrator"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/outbox"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/postgres"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/service"
)

func main() {
	run := run
	if len(os.Args) > 1 {
		run = admin
	}
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "ordersd:", err)
		if errors.Is(err, errUsage) {
			fmt.Fprintln(os.Stderr, adminUsage)
		}
		os.Exit(1)
	}
}

// admin runs an operator command (ordersd sagas ...) with the daemon's
// configuration and exits.
func admin() error {
	cfg, err := config.Load(config.Orders)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	db, err := postgres.Open(ctx, cfg.DatabaseURL, 2)
	if err != nil {
		return err
	}
	defer db.Close()
	logger := service.NewLogger(os.Stderr, cfg.LogLevel, string(cfg.Service))
	return runAdmin(ctx, orchestrator.New(postgres.NewStore(db), logger), os.Args[1:], os.Stdout)
}

func run() error {
	cfg, err := config.Load(config.Orders)
	if err != nil {
		return err
	}
	logger := service.NewLogger(os.Stdout, cfg.LogLevel, string(cfg.Service))

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// The database comes first: ordersd cannot do anything without it, so
	// it fails at start rather than serving a readiness probe that never
	// turns green. Migrations run under an advisory lock, once for all
	// instances starting together.
	startCtx, cancelStart := context.WithTimeout(ctx, 30*time.Second)
	db, err := postgres.Open(startCtx, cfg.DatabaseURL, cfg.DBMaxConns)
	if err == nil {
		err = postgres.Migrate(startCtx, db)
	}
	cancelStart()
	if err != nil {
		return err
	}
	defer db.Close()

	kc, err := kafka.NewClient(kafka.Options{Brokers: cfg.KafkaBrokers, ClientID: string(cfg.Service), Logger: logger})
	if err != nil {
		return err
	}
	defer kc.Close()

	// ordersd owns the topology: it creates the command, reply and
	// dead-letter topics, retrying until the broker is reachable.
	go func() {
		if err := kc.EnsureTopicsRetrying(ctx, message.Topics(), cfg.KafkaReplication, 2*time.Second); err == nil {
			logger.Info("kafka topics ready", slog.Int("topics", len(message.Topics())))
		}
	}()

	// The relay publishes what sagas wrote to the outbox. The store wakes
	// it after each commit that queued messages; other instances' rows
	// are picked up by its poll. It stops with the process and is waited
	// for before the database closes.
	var relay *outbox.Relay
	store := postgres.NewStore(db, postgres.OnOutbox(func() { relay.Wake() }))
	relay = outbox.New(store, kc, logger, outbox.Options{})
	relayCtx, stopRelay := context.WithCancel(context.Background())
	relayDone := make(chan struct{})
	go func() {
		defer close(relayDone)
		_ = relay.Run(relayCtx)
	}()
	defer func() {
		stopRelay()
		<-relayDone
		logger.Info("outbox relay stopped")
	}()

	// The orchestrator applies participants' replies as a member of one
	// consumer group, so several ordersd instances share the partitions of
	// saga.replies. It stops with the shutdown signal (in-flight replies
	// finish and are committed) and before the database closes.
	reg := metrics.NewRegistry(logger)
	metrics.RegisterProcess(reg, time.Now())
	orch := orchestrator.New(store, logger, orchestrator.WithMetrics(orchestrator.NewMetrics(reg, store)))
	consumerOpts := kafka.ConsumerOptions{
		Brokers: cfg.KafkaBrokers, Group: orchestrator.Group, Topics: []string{message.TopicSagaReplies},
		DeadLetters: kc, Logger: logger,
	}
	kafka.Instrument(reg, &consumerOpts)
	consumer, err := kafka.NewConsumer(consumerOpts, orch.HandleReply)
	if err != nil {
		return err
	}
	consumerDone := make(chan struct{})
	go func() {
		defer close(consumerDone)
		if err := consumer.Run(ctx); err != nil {
			logger.Error("reply consumer stopped", slog.Any("error", err))
		}
	}()
	defer func() {
		<-consumerDone
		logger.Info("reply consumer stopped")
	}()
	// Inbox entries are kept a week, well beyond the retention of
	// saga.replies, so no reply can be replayed after its entry is gone.
	go orch.PruneInbox(ctx, 7*24*time.Hour, time.Hour)
	// The sweeper retries commands whose reply never came and, once their
	// attempts are spent, compensates; with several instances each sweeps,
	// and the saga's row lock lets one of them move a given saga.
	sweepDone := make(chan struct{})
	go func() {
		defer close(sweepDone)
		orch.RunTimeouts(ctx, cfg.TimeoutSweep)
	}()
	defer func() { <-sweepDone }()

	srv := service.New(logger, service.Options{
		Addr:            cfg.HTTPAddr,
		ShutdownDrain:   cfg.ShutdownDrain,
		ShutdownTimeout: cfg.ShutdownTimeout,
		Check: func(ctx context.Context) error {
			if err := db.PingContext(ctx); err != nil {
				return fmt.Errorf("postgres: %w", err)
			}
			return kc.Ping(ctx)
		},
	})
	if cfg.AdminToken == "" {
		logger.Info("admin API disabled: SAGA_ADMIN_TOKEN is not set")
	}
	return srv.Run(ctx, httpapi.NewHandler(logger, httpapi.Options{
		Ready: srv.Ready, Orders: orch, AdminToken: cfg.AdminToken, Metrics: reg,
	}))
}
