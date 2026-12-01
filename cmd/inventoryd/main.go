// Command inventoryd owns stock levels and reservations, and answers the orchestrator's reserve and release commands.
package main

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/Nguyenngoctruong274/go-saga-orders/internal/choreography"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/config"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/inventory"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/kafka"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/message"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/participant"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/service"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "inventoryd:", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load(config.Inventory)
	if err != nil {
		return err
	}
	logger := service.NewLogger(os.Stdout, cfg.LogLevel, string(cfg.Service))

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	return participant.Run(ctx, cfg, logger, participant.Daemon{
		Topic:    message.TopicInventoryCommands,
		Migrate:  inventory.Migrate,
		Handlers: inventory.Handlers(),
		Events: func(rt *participant.Runtime) kafka.Handler {
			return choreography.NewParticipant(rt, string(cfg.Service), inventory.Handlers(), choreography.InventoryReactions).HandleEvent
		},
		Setup: func(ctx context.Context, db *sql.DB) error {
			if len(cfg.InitialStock) == 0 {
				return nil
			}
			logger.Info("setting stock levels", slog.Int("skus", len(cfg.InitialStock)))
			return inventory.Restock(ctx, db, cfg.InitialStock)
		},
	})
}
