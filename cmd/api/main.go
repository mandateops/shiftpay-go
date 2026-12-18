// Command api serves the ShiftPay HTTP API. It holds no provider credential.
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

	"github.com/mandateops/shiftpay-go/internal/api"
	"github.com/mandateops/shiftpay-go/internal/auth"
	"github.com/mandateops/shiftpay-go/internal/config"
)

// minSecretLength is the shortest HS256 secret accepted.
const minSecretLength = 32

func main() {
	if len(os.Args) > 1 && os.Args[1] == "probe" {
		os.Exit(probe())
	}
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(log); err != nil {
		log.Error("api stopped", "err", err)
		os.Exit(1)
	}
}

// probe exits 0 when the local API reports ready. It serves container healthchecks in an image
// that has no shell or curl.
func probe() int {
	addr := os.Getenv("LISTEN_ADDR")
	if addr == "" || addr[0] == ':' {
		addr = "127.0.0.1" + addr
	}
	if addr == "127.0.0.1" {
		addr += ":8080"
	}
	c := http.Client{Timeout: 2 * time.Second}
	resp, err := c.Get("http://" + addr + "/health/ready")
	if err != nil {
		return 1
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return 1
	}
	return 0
}

func run(log *slog.Logger) error {
	var env config.Env
	dbURL := env.Required("DATABASE_URL")
	secret := env.String("JWT_HS256_SECRET", "")
	static := env.ServiceCredentials()
	threshold := env.Int("TWO_PERSON_THRESHOLD_MINOR", 0)
	manualDeposits := env.Bool("SHIFTPAY_MANUAL_DEPOSITS")
	addr := env.String("LISTEN_ADDR", ":8080")
	if err := env.Err(); err != nil {
		return err
	}
	var authn auth.Chain
	if secret != "" {
		if len(secret) < minSecretLength {
			return errors.New("JWT_HS256_SECRET must be at least 32 bytes")
		}
		authn = append(authn, auth.JWT{Secret: []byte(secret)})
	}
	if len(static) > 0 {
		authn = append(authn, static)
	}
	if len(authn) == 0 {
		return errors.New("configure JWT_HS256_SECRET or service tokens")
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	pool, err := pgxpool.New(ctx, dbURL)
	if err != nil {
		return err
	}
	defer pool.Close()
	srv := &api.Server{DB: pool, Auth: authn, Log: log, Cfg: api.Config{TwoPersonThresholdMinor: threshold, ManualDeposits: manualDeposits}}
	hs := &http.Server{Addr: addr, Handler: srv.Router(), ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout: 15 * time.Second, WriteTimeout: 30 * time.Second, IdleTimeout: 60 * time.Second}
	go func() {
		<-ctx.Done()
		sctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		_ = hs.Shutdown(sctx)
	}()
	log.Info("api listening", "addr", addr)
	if err := hs.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}
