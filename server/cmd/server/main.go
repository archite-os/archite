package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"github.com/archite-os/archite/server/internal/app"
	"github.com/archite-os/archite/server/internal/config"
	"github.com/archite-os/archite/server/internal/obs"
)

var version = "dev"

func main() {
	cfg := config.Load(version)
	logger := obs.New(obs.Config{
		Level:  cfg.LogLevel,
		Format: cfg.LogFormat,
		Writer: os.Stdout,
	})

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := app.Run(ctx, cfg, logger); err != nil {
		stop()
		logger.Error("archite-server stopped with error", "err", err)
		os.Exit(1)
	}
}
