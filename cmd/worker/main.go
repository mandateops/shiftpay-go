// Command worker submits payouts to Paystack, reconciles unresolved ones and receives Paystack
// notifications. It is the only process that holds the Paystack secret key.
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

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mandateops/shiftpay-go/internal/config"
	"github.com/mandateops/shiftpay-go/internal/payout"
	"github.com/mandateops/shiftpay-go/internal/paystack"
	"github.com/mandateops/shiftpay-go/internal/worker"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(log); err != nil {
		log.Error("worker stopped", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	var env config.Env
	dbURL := env.Required("DATABASE_URL")
	baseURL := env.Required("PAYSTACK_BASE_URL")
	secret := env.Required("PAYSTACK_SECRET_KEY")
	allowLive := env.Bool("PAYSTACK_ALLOW_LIVE")
	cfg := worker.Config{
		Policy: payout.Policy{
			RetryDelay:  env.Duration("RETRY_DELAY", payout.DefaultPolicy.RetryDelay),
			CheckDelay:  env.Duration("CHECK_DELAY", payout.DefaultPolicy.CheckDelay),
			MaxAttempts: int(env.Int("MAX_ATTEMPTS", int64(payout.DefaultPolicy.MaxAttempts))),
			MaxChecks:   int(env.Int("MAX_CHECKS", int64(payout.DefaultPolicy.MaxChecks))),
		},
		Lease:        env.Duration("LEASE", 30*time.Second),
		BatchSize:    int(env.Int("BATCH_SIZE", 1)),
		BulkInterval: env.Duration("BULK_INTERVAL", 5*time.Second),
		Poll:         env.Duration("POLL", time.Second),
	}
	requestTimeout := env.Duration("PAYSTACK_TIMEOUT", 10*time.Second)
	webhookAddr := env.String("WEBHOOK_ADDR", ":8081")
	metricsAddr := env.String("METRICS_ADDR", "127.0.0.1:9090")
	if err := env.Err(); err != nil {
		return err
	}
	if requestTimeout >= cfg.Lease {
		return errors.New("PAYSTACK_TIMEOUT must be shorter than LEASE, or a second worker could recover a live attempt")
	}
	if cfg.BatchSize > 1 && cfg.BulkInterval >= cfg.Lease {
		return errors.New("BULK_INTERVAL must be shorter than LEASE, or a lease could lapse while a bulk send waits")
	}
	if cfg.Policy.CheckDelay < requestTimeout {
		return errors.New("CHECK_DELAY must be at least PAYSTACK_TIMEOUT, so a recovered attempt can land before it is read")
	}
	client, err := paystack.New(paystack.Config{BaseURL: baseURL, SecretKey: secret, Timeout: requestTimeout, AllowLive: allowLive})
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	pool, err := pgxpool.New(ctx, dbURL)
	if err != nil {
		return err
	}
	defer pool.Close()

	mux := http.NewServeMux()
	mux.Handle("/v1/webhooks/paystack", worker.WebhookHandler(pool, secret))
	mux.HandleFunc("/health/live", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	servers := []*http.Server{
		{Addr: webhookAddr, Handler: mux, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second},
		{Addr: metricsAddr, Handler: worker.Metrics(pool), ReadHeaderTimeout: 5 * time.Second},
	}
	for _, s := range servers {
		go func(s *http.Server) {
			if err := s.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
				log.Error("listener failed", "addr", s.Addr, "err", err)
				stop()
			}
		}(s)
	}
	log.Info("worker running", "webhook", webhookAddr, "metrics", metricsAddr, "batch", cfg.BatchSize)
	err = worker.New(pool, client, cfg, log).Run(ctx)
	for _, s := range servers {
		sctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		_ = s.Shutdown(sctx)
		cancel()
	}
	if errors.Is(err, context.Canceled) {
		return nil
	}
	return err
}
