package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"

	"github.com/jackc/pgx/v5"

	"github.com/mandateops/shiftpay-go/internal/auth"
)

type result struct {
	Status int
	Body   any
}

// idempotent runs fn inside one serializable-enough transaction guarded by
// (tenant, routeFamily, Idempotency-Key). Same key + same request hash replays the stored
// response; same key + different hash returns 409. State change, ledger, outbox and the
// command record commit atomically.
func (s *Server) idempotent(w http.ResponseWriter, r *http.Request, p auth.Principal, routeFamily, requestHash string,
	fn func(ctx context.Context, tx pgx.Tx) (result, error)) {
	key := r.Header.Get("Idempotency-Key")
	if len(key) < 8 || len(key) > 128 || !isASCIIPrintable(key) {
		problem(w, 400, "idempotency_key_required", "Idempotency-Key header must be 8-128 printable ASCII characters")
		return
	}
	// The stored hash covers the caller, so another principal reusing the key gets 409, never someone
	// else's recorded response.
	requestHash = canonicalHash([]string{p.Subject, requestHash})
	ctx := r.Context()
	tx, err := s.DB.Begin(ctx)
	if err != nil {
		s.fail(w, err)
		return
	}
	defer tx.Rollback(ctx)

	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, p.Tenant+"|"+routeFamily+"|"+key); err != nil {
		s.fail(w, err)
		return
	}
	var storedHash string
	var storedStatus int
	var storedBody json.RawMessage
	err = tx.QueryRow(ctx, `SELECT request_hash, status_code, response FROM commands WHERE tenant_id=$1 AND route_family=$2 AND idempotency_key=$3`,
		p.Tenant, routeFamily, key).Scan(&storedHash, &storedStatus, &storedBody)
	if err == nil {
		if storedHash != requestHash {
			problem(w, 409, "idempotency_conflict", "Idempotency-Key reused with a different request body")
			return
		}
		w.Header().Set("Idempotent-Replayed", "true")
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(storedStatus)
		_, _ = w.Write(storedBody)
		return
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		s.fail(w, err)
		return
	}

	res, err := fn(ctx, tx)
	if err != nil {
		// Business errors are not cached: the client may correct state and retry with the same key.
		s.fail(w, err)
		return
	}
	body, _ := json.Marshal(res.Body)
	if _, err := tx.Exec(ctx, `INSERT INTO commands (tenant_id, route_family, idempotency_key, request_hash, status_code, response, actor_id)
		VALUES ($1,$2,$3,$4,$5,$6,$7)`, p.Tenant, routeFamily, key, requestHash, res.Status, body, p.Subject); err != nil {
		s.fail(w, err)
		return
	}
	if err := tx.Commit(ctx); err != nil {
		s.fail(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(res.Status)
	_, _ = w.Write(body)
}

func isASCIIPrintable(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] < 0x21 || s[i] > 0x7e {
			return false
		}
	}
	return true
}
