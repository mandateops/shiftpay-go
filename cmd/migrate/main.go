// Command migrate applies the schema, then optionally creates a bootstrap tenant for development
// and audit deployments (SHIFTPAY_BOOTSTRAP_TENANT).
package main

import (
	"context"
	"fmt"
	"os"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mandateops/shiftpay-go/internal/config"
	"github.com/mandateops/shiftpay-go/internal/migrations"
)

func main() {
	if err := run(context.Background()); err != nil {
		fmt.Fprintln(os.Stderr, "migrate:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context) error {
	var env config.Env
	dbURL := env.Required("DATABASE_URL")
	tenant := env.String("SHIFTPAY_BOOTSTRAP_TENANT", "")
	if err := env.Err(); err != nil {
		return err
	}
	pool, err := pgxpool.New(ctx, dbURL)
	if err != nil {
		return err
	}
	defer pool.Close()
	if len(os.Args) > 1 && os.Args[1] == "down" {
		return migrations.Down(ctx, pool)
	}
	if err := migrations.Up(ctx, pool); err != nil {
		return err
	}
	if tenant != "" {
		_, err = pool.Exec(ctx, `INSERT INTO tenants (id) VALUES ($1) ON CONFLICT DO NOTHING`, tenant)
	}
	return err
}
