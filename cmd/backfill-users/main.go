package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/metabrainz/synapse/internal/accounts"
	"github.com/metabrainz/synapse/internal/config"
	"github.com/metabrainz/synapse/internal/store"
)

func main() {
	cfgPath := flag.String("config", "config.yaml", "path to config file")
	metabrainzDSN := flag.String("metabrainz-dsn", "", "MetaBrainz database DSN (read only)")
	batch := flag.Int("batch", 1000, "users per Synapse transaction")
	flag.Parse()

	if *metabrainzDSN == "" || *batch < 1 {
		fmt.Fprintln(os.Stderr, "usage: backfill-users [-config path] [-batch n] -metabrainz-dsn dsn")
		os.Exit(1)
	}

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		slog.Error("load config", "err", err)
		os.Exit(1)
	}

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	pool, err := store.NewPool(ctx, cfg.Postgres, 1)
	if err != nil {
		slog.Error("postgres", "err", err)
		os.Exit(1)
	}
	defer pool.Close()

	mbCfg, err := pgxpool.ParseConfig(*metabrainzDSN)
	if err != nil {
		slog.Error("metabrainz dsn", "err", err)
		os.Exit(1)
	}
	mbCfg.ConnConfig.RuntimeParams["default_transaction_read_only"] = "on"
	metabrainz, err := pgxpool.NewWithConfig(ctx, mbCfg)
	if err != nil {
		slog.Error("metabrainz postgres", "err", err)
		os.Exit(1)
	}
	defer metabrainz.Close()

	stats, err := accounts.New(pool).Backfill(ctx, metabrainz, *batch)
	if err != nil {
		slog.Error("backfill", "read", stats.Read, "err", err)
		os.Exit(1)
	}
	slog.Info("backfill: done", "read", stats.Read, "invalid_email", stats.Invalid,
		"users_written", stats.Users, "channels_written", stats.Channels,
		"unchanged_or_deleted", stats.Read-stats.Invalid-stats.Channels)
}
