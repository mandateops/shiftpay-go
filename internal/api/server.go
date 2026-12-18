// Package api is ShiftPay's HTTP surface: auth, idempotent commands, problem+json errors.
package api

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mandateops/shiftpay-go/internal/auth"
	"github.com/mandateops/shiftpay-go/internal/migrations"
)

type Config struct {
	// Runs with total above this need two distinct approvers. 0 disables the second approval.
	TwoPersonThresholdMinor int64
	MaxBodyBytes            int64
	// ManualDeposits enables POST /v1/funding/deposits. A live deployment feeds funds from bank
	// reconciliation instead: one finance_admin credential must not be able to mint balance.
	ManualDeposits bool
}

// Server is the HTTP API. It holds no provider credential.
type Server struct {
	DB   *pgxpool.Pool
	Auth auth.Authenticator
	Cfg  Config
	Log  *slog.Logger
}

func (s *Server) Router() http.Handler {
	r := chi.NewRouter()
	r.Use(middleware.RequestID, s.securityHeaders)
	r.Get("/health/live", func(w http.ResponseWriter, _ *http.Request) { writeJSON(w, 200, map[string]string{"status": "ok"}) })
	r.Get("/health/ready", s.ready)
	r.Group(func(r chi.Router) {
		r.Use(s.authenticate)
		r.Post("/v1/funding/deposits", s.createDeposit)
		r.Post("/v1/recipients", s.createRecipient)
		r.Get("/v1/recipients/{id}", s.getRecipient)
		r.Post("/v1/recipients/{id}/verify", s.verifyRecipient)
		r.Post("/v1/pay-runs", s.createPayRun)
		r.Get("/v1/pay-runs/{id}", s.getPayRun)
		r.Get("/v1/pay-runs/{id}/items", s.listItems)
		r.Post("/v1/pay-runs/{id}/validate", s.validatePayRun)
		r.Post("/v1/pay-runs/{id}/submit", s.submitPayRun)
		r.Post("/v1/pay-runs/{id}/approve", s.approvePayRun)
		r.Post("/v1/pay-runs/{id}/dispatch", s.dispatchPayRun)
		r.Post("/v1/pay-runs/{id}/reconcile", s.reconcilePayRun)
		r.Get("/v1/reconciliation/runs/{id}", s.getReconciliation)
		r.Get("/v1/payouts/{id}/history", s.payoutHistory)
		r.Get("/v1/payouts/{id}/capacity", s.payoutCapacity)
	})
	return r
}

func (s *Server) securityHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Referrer-Policy", "no-referrer")
		max := s.Cfg.MaxBodyBytes
		if max == 0 {
			max = 1 << 20
		}
		r.Body = http.MaxBytesReader(w, r.Body, max)
		next.ServeHTTP(w, r)
	})
}

func (s *Server) authenticate(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tok, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if !ok {
			problem(w, 401, "unauthenticated", "missing bearer token")
			return
		}
		p, err := s.Auth.Authenticate(tok)
		if err != nil {
			problem(w, 401, "unauthenticated", "invalid token")
			return
		}
		next.ServeHTTP(w, r.WithContext(auth.With(r.Context(), p)))
	})
}

func (s *Server) ready(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	v, err := migrations.Current(ctx, s.DB)
	if err != nil || v != migrations.Latest {
		problem(w, 503, "not_ready", "database unavailable or schema version incompatible")
		return
	}
	writeJSON(w, 200, map[string]any{"status": "ready", "schemaVersion": v})
}

// ---- errors ----

type apiError struct {
	Status int
	Code   string
	Detail string
	Extra  map[string]any
}

func (e *apiError) Error() string { return e.Code + ": " + e.Detail }

func errf(status int, code, detail string) *apiError {
	return &apiError{Status: status, Code: code, Detail: detail}
}

func problem(w http.ResponseWriter, status int, code, detail string) {
	problemExtra(w, &apiError{Status: status, Code: code, Detail: detail})
}

func problemExtra(w http.ResponseWriter, e *apiError) {
	body := map[string]any{"type": "https://shiftpay.example/problems/" + e.Code, "title": e.Code, "status": e.Status, "detail": e.Detail}
	for k, v := range e.Extra {
		body[k] = v
	}
	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(e.Status)
	_ = json.NewEncoder(w).Encode(body)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func (s *Server) fail(w http.ResponseWriter, err error) {
	var ae *apiError
	if errors.As(err, &ae) {
		problemExtra(w, ae)
		return
	}
	if errors.Is(err, pgx.ErrNoRows) {
		problem(w, 404, "not_found", "resource not found")
		return
	}
	s.Log.Error("internal error", "err", err) // logged once, here, at the boundary
	problem(w, 500, "internal", "internal error")
}

func require(r *http.Request, roles ...auth.Role) (auth.Principal, error) {
	p, _ := auth.From(r.Context())
	if !p.Has(roles...) {
		return p, errf(403, "forbidden", "missing required role")
	}
	return p, nil
}

func decode(r *http.Request, v any) ([]byte, error) {
	var raw json.RawMessage
	dec := json.NewDecoder(r.Body)
	if err := dec.Decode(&raw); err != nil {
		return nil, errf(400, "bad_request", "invalid JSON body")
	}
	d := json.NewDecoder(strings.NewReader(string(raw)))
	d.DisallowUnknownFields()
	if err := d.Decode(v); err != nil {
		return nil, errf(400, "bad_request", err.Error())
	}
	return raw, nil
}

// canonicalHash hashes a re-marshalled value so key order/whitespace differences don't cause false 409s.
func canonicalHash(v any) string {
	b, _ := json.Marshal(v)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// auditEntry is one append-only record of a sensitive command.
type auditEntry struct {
	aggregateType string
	aggregateID   string
	action        string
	reason        string
}

// audit records who did what, why, and under which request, in the command's transaction.
func audit(ctx context.Context, tx pgx.Tx, p auth.Principal, e auditEntry) error {
	_, err := tx.Exec(ctx, `INSERT INTO audit_events (tenant_id, aggregate_type, aggregate_id, action, actor_id, reason, correlation_id)
		VALUES ($1, $2, $3, $4, $5, $6, $7)`, p.Tenant, e.aggregateType, e.aggregateID, e.action, p.Subject, nullIfEmpty(e.reason), middleware.GetReqID(ctx))
	return err
}

func nullIfEmpty(s string) any {
	if s == "" {
		return nil
	}
	return s
}
