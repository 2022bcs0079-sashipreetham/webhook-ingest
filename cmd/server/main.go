package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/convin/webhook-ingest/internal/config"
	"github.com/convin/webhook-ingest/internal/httpapi"
	"github.com/convin/webhook-ingest/internal/ingest"
	"github.com/convin/webhook-ingest/internal/redisclient"
	"github.com/convin/webhook-ingest/internal/stats"
	"github.com/convin/webhook-ingest/internal/store"
)

const shutdownTimeout = 10 * time.Second

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	cfg := config.Load()

	ctx := context.Background()

	// Connect to PostgreSQL.
	st, err := store.New(ctx, cfg.PostgresDSN, cfg.DBMaxConns)
	if err != nil {
		log.Error("connect postgres", "err", err)
		os.Exit(1)
	}
	defer st.Close()

	// Connect to Redis.
	rdb, err := redisclient.New(ctx, cfg.RedisAddr)
	if err != nil {
		log.Error("connect redis", "err", err)
		os.Exit(1)
	}
	defer func() {
		_ = rdb.Close()
	}()

	statsCache := stats.NewCache()

	durableStats, err := st.AllAccountStats(ctx)
	if err != nil {
		log.Error("load account stats", "err", err)
		os.Exit(1)
	}

	cacheStats := make(map[string]stats.AccountStats, len(durableStats))
	for accountID, durable := range durableStats {
		cacheStats[accountID] = stats.AccountStats{
			CallCount:        durable.CallCount,
			TotalDurationSec: durable.TotalDurationSec,
		}
	}
	statsCache.Load(cacheStats)

	log.Info("loaded account stats", "accounts", len(cacheStats))

	svc := ingest.New(
		st,
		statsCache,
		rdb,
		log,
	)

	// ---------------------------------------------------------
	// Start application-owned recording worker.
	// ---------------------------------------------------------

	appCtx, appCancel := context.WithCancel(context.Background())
	defer appCancel()

	worker := ingest.NewRecordingWorker(st, log)
	worker.Start(appCtx)

	// ---------------------------------------------------------
	// Start HTTP server.
	// ---------------------------------------------------------

	srv := &http.Server{
		Addr:    cfg.HTTPAddr,
		Handler: httpapi.NewRouter(svc, log),
	}

	go func() {
		log.Info("listening", "addr", cfg.HTTPAddr)

		if err := srv.ListenAndServe(); err != nil &&
			!errors.Is(err, http.ErrServerClosed) {
			log.Error("server stopped", "err", err)
			os.Exit(1)
		}
	}()

	// ---------------------------------------------------------
	// Wait for shutdown signal.
	// ---------------------------------------------------------

	stop := make(chan os.Signal, 1)
	signal.Notify(
		stop,
		os.Interrupt,
		syscall.SIGTERM,
	)

	<-stop

	log.Info("shutting down")

	// ---------------------------------------------------------
	// Gracefully stop HTTP server.
	// ---------------------------------------------------------

	shutdownCtx, shutdownCancel := context.WithTimeout(
		context.Background(),
		shutdownTimeout,
	)
	defer shutdownCancel()

	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Error("http server shutdown", "err", err)
	}

	// ---------------------------------------------------------
	// Stop recording worker.
	// ---------------------------------------------------------

	log.Info("stopping recording worker")

	appCancel()

	// Wait until the worker goroutine exits.
	worker.Wait()

	log.Info("recording worker stopped")

	// PostgreSQL and Redis are closed by the deferred calls above.
	log.Info("shutdown complete")
}
