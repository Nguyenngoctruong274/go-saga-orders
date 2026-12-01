// Command paymentd owns payment authorizations, and answers the orchestrator's authorize and void commands.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/Nguyenngoctruong274/go-saga-orders/internal/choreography"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/config"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/kafka"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/message"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/participant"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/payment"
	"github.com/Nguyenngoctruong274/go-saga-orders/internal/service"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "paymentd:", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load(config.Payment)
	if err != nil {
		return err
	}
	logger := service.NewLogger(os.Stdout, cfg.LogLevel, string(cfg.Service))

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	logger.Info("payment limit", slog.Int64("limit_minor", cfg.PaymentLimitMinor))
	return participant.Run(ctx, cfg, logger, participant.Daemon{
		Topic:    message.TopicPaymentCommands,
		Migrate:  payment.Migrate,
		Handlers: payment.Handlers(cfg.PaymentLimitMinor),
		Events: func(rt *participant.Runtime) kafka.Handler {
			return choreography.NewParticipant(rt, string(cfg.Service), payment.Handlers(cfg.PaymentLimitMinor), choreography.PaymentReactions).HandleEvent
		},
	})
}
