// Command api runs the submission API.
package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"submissionapi/internal/httpapi"
	"submissionapi/internal/migrate"
	"submissionapi/internal/store"
	"submissionapi/migrations"
)

const defaultDatabaseURL = "postgres://app:app@localhost:5433/submissions?sslmode=disable"

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	addr := envOr("ADDR", ":8080")
	databaseURL := envOr("DATABASE_URL", defaultDatabaseURL)

	// ctx is cancelled on Ctrl+C or SIGTERM (docker stop), which starts the shutdown.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	cfg, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		return err
	}
	// Postgres allows 100 connections by default. 50 leaves room for Debezium,
	// the Flink sink and psql, and more would not help a 1-CPU database anyway.
	cfg.MaxConns = 50

	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return err
	}
	defer pool.Close()

	if err := pool.Ping(ctx); err != nil {
		return err
	}
	if err := migrate.Run(ctx, pool, migrations.FS); err != nil {
		return err
	}

	// Timeouts stop a slow or stuck client from holding a connection forever.
	// Read and write are generous on purpose: if the database or the machine
	// stalls for a few seconds, a request should be slow, not lose its response.
	srv := &http.Server{
		Addr:              addr,
		Handler:           httpapi.NewRouter(store.New(pool)),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       120 * time.Second,
	}

	serverErr := make(chan error, 1)
	go func() {
		log.Printf("api listening on %s", addr)
		serverErr <- srv.ListenAndServe()
	}()

	select {
	case err := <-serverErr:
		return err // could not start, e.g. the port is in use
	case <-ctx.Done():
	}

	// Graceful shutdown: stop accepting new requests and give the ones in
	// flight up to 10 seconds to finish before the pool is closed.
	log.Print("shutting down")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
