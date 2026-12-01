package participant

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"time"

	"github.com/Nguyenngoctruong274/go-saga-orders/internal/config"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/httpapi"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/kafka"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/message"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/metrics"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/postgres"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/service"
)

// Daemon describes one participant service.
type Daemon struct {
	// Topic is the command topic it consumes; its consumer group is the
	// service name.
	Topic    string
	Migrate  func(context.Context, *sql.DB) error
	Handlers map[string]Handler
	// Setup runs once after migrations, for example to load stock.
	Setup func(context.Context, *sql.DB) error
	// Events, in choreography mode, returns the handler of order.events
	// built on the runtime; the daemon then consumes order.events instead
	// of Topic.
	Events func(*Runtime) kafka.Handler
}

// Run is the whole life of a participant daemon: database (opened,
// migrated, set up), Kafka client, command consumer with the inbox,
// inbox pruning, and the HTTP probes, until ctx ends. Shutdown fails
// readiness, stops consuming (handled commands are committed), then
// closes the database.
func Run(ctx context.Context, cfg config.Config, logger *slog.Logger, d Daemon) error {
	startCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	db, err := postgres.Open(startCtx, cfg.DatabaseURL, cfg.DBMaxConns)
	if err == nil {
		err = d.Migrate(startCtx, db)
		if err == nil && d.Setup != nil {
			err = d.Setup(startCtx, db)
		}
	}
	cancel()
	if err != nil {
		if db != nil {
			_ = db.Close()
		}
		return err
	}
	defer db.Close()

	kc, err := kafka.NewClient(kafka.Options{Brokers: cfg.KafkaBrokers, ClientID: string(cfg.Service), Logger: logger})
	if err != nil {
		return err
	}
	defer kc.Close()

	reg := metrics.NewRegistry(logger)
	metrics.RegisterProcess(reg, time.Now())
	rt := New(db, kc, string(cfg.Service), d.Handlers, logger)
	rt.Instrument(reg)
	if cfg.FaultFailRate > 0 || cfg.FaultDropReplyRate > 0 {
		rt.InjectFaults(Faults{FailBefore: cfg.FaultFailRate, DropReply: cfg.FaultDropReplyRate})
		logger.Warn("fault injection is on", slog.Float64("fail_rate", cfg.FaultFailRate),
			slog.Float64("drop_reply_rate", cfg.FaultDropReplyRate))
	}
	consumerOpts := kafka.ConsumerOptions{
		Brokers: cfg.KafkaBrokers, Group: string(cfg.Service), Topics: []string{d.Topic}, DeadLetters: kc, Logger: logger,
	}
	handle := rt.HandleCommand
	if cfg.Mode == config.Choreography {
		if d.Events == nil {
			return fmt.Errorf("%s has no choreography reactions", cfg.Service)
		}
		consumerOpts.Group, consumerOpts.Topics, handle = string(cfg.Service)+"-choreography", []string{message.TopicOrderEvents}, d.Events(rt)
		logger.Info("choreography mode: reacting to order.events")
	}
	kafka.Instrument(reg, &consumerOpts)
	consumer, err := kafka.NewConsumer(consumerOpts, handle)
	if err != nil {
		return err
	}
	consumerDone := make(chan struct{})
	go func() {
		defer close(consumerDone)
		if err := consumer.Run(ctx); err != nil {
			logger.Error("command consumer stopped", slog.Any("error", err))
		}
	}()
	defer func() {
		<-consumerDone
		logger.Info("command consumer stopped")
	}()
	go pruneLoop(ctx, db, logger)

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
	return srv.Run(ctx, httpapi.NewHandler(logger, httpapi.Options{Ready: srv.Ready, Metrics: reg}))
}

// pruneLoop keeps the inbox a week, beyond the retention of the command
// topics.
func pruneLoop(ctx context.Context, db *sql.DB, logger *slog.Logger) {
	t := time.NewTicker(time.Hour)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		if n, err := PruneInbox(ctx, db, 7*24*time.Hour); err != nil && ctx.Err() == nil {
			logger.Warn("pruning the inbox failed", slog.Any("error", err))
		} else if n > 0 {
			logger.Info("inbox pruned", slog.Int64("rows", n))
		}
	}
}
