package api

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"regexp"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5"

	"github.com/mandateops/shiftpay-go/internal/auth"
	"github.com/mandateops/shiftpay-go/internal/domain"
)

type recipientRequest struct {
	ExternalWorkerID string `json:"externalWorkerId"`
	DisplayName      string `json:"displayName"`
	Country          string `json:"country"`
	Currency         string `json:"currency"`
	BankAccountToken string `json:"bankAccountToken"`
	BankCode         string `json:"bankCode"`
}

type recipientCreated struct {
	RecipientID string `json:"recipientId"`
	Version     int    `json:"version"`
	Status      string `json:"status"`
}

type recipientView struct {
	RecipientID           string `json:"recipientId"`
	ExternalWorkerID      string `json:"externalWorkerId"`
	DisplayName           string `json:"displayName"`
	Version               int    `json:"version"`
	Status                string `json:"status"`
	MaskedAccount         string `json:"maskedAccount"`
	ProviderRecipientCode string `json:"providerRecipientCode"`
}

// recipientToken is a Paystack recipient code produced by the tenant's tokenisation step. ShiftPay
// never receives raw account numbers, so the API needs no Paystack secret.
var (
	recipientToken = regexp.MustCompile(`^RCP_[0-9a-z]{6,64}$`)
	bankCode       = regexp.MustCompile(`^[0-9]{3,10}$`)
	externalID     = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,64}$`)
)

func (req recipientRequest) valid() bool {
	return externalID.MatchString(req.ExternalWorkerID) && req.DisplayName != "" && len(req.DisplayName) <= 200 &&
		req.Country == "ZA" && req.Currency == "ZAR" && recipientToken.MatchString(req.BankAccountToken) && bankCode.MatchString(req.BankCode)
}

// createRecipient registers a worker's bank destination as a new version. Any earlier version is
// superseded, so a pay run approved against it cannot be dispatched.
func (s *Server) createRecipient(w http.ResponseWriter, r *http.Request) {
	p, err := require(r, auth.FinanceMaker)
	if err != nil {
		s.fail(w, err)
		return
	}
	var req recipientRequest
	if _, err := decode(r, &req); err != nil {
		s.fail(w, err)
		return
	}
	if !req.valid() {
		s.fail(w, errf(422, "invalid_recipient", "externalWorkerId, displayName, country ZA, currency ZAR, bankAccountToken (RCP_ code) and numeric bankCode required"))
		return
	}
	fp := sha256.Sum256([]byte(p.Tenant + "|" + req.BankCode + "|" + req.BankAccountToken))
	fingerprint := hex.EncodeToString(fp[:])
	masked := "RCP_…" + req.BankAccountToken[len(req.BankAccountToken)-4:]
	s.idempotent(w, r, p, "recipients.create", canonicalHash(req), func(ctx context.Context, tx pgx.Tx) (result, error) {
		var workerID string
		if err := tx.QueryRow(ctx, `INSERT INTO workers (id, tenant_id, external_worker_id) VALUES ($1, $2, $3)
			ON CONFLICT (tenant_id, external_worker_id) DO UPDATE SET external_worker_id = EXCLUDED.external_worker_id RETURNING id`,
			domain.NewID("wrk"), p.Tenant, req.ExternalWorkerID).Scan(&workerID); err != nil {
			return result{}, err
		}
		// The conflict update above row-locks the worker, serialising version numbering.
		var version int
		if err := tx.QueryRow(ctx, `SELECT coalesce(max(version), 0) + 1 FROM recipients WHERE worker_id = $1`, workerID).Scan(&version); err != nil {
			return result{}, err
		}
		if _, err := tx.Exec(ctx, `UPDATE recipients SET status = 'superseded' WHERE worker_id = $1 AND status <> 'superseded'`, workerID); err != nil {
			return result{}, err
		}
		id := domain.NewID("rcp")
		if _, err := tx.Exec(ctx, `INSERT INTO recipients (id, tenant_id, worker_id, version, display_name, bank_code, provider_recipient_code,
			bank_fingerprint, masked_account, status, created_by) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, 'pending_validation', $10)`,
			id, p.Tenant, workerID, version, req.DisplayName, req.BankCode, req.BankAccountToken, fingerprint, masked, p.Subject); err != nil {
			return result{}, err
		}
		if err := audit(ctx, tx, p, auditEntry{aggregateType: "recipient", aggregateID: id, action: "created"}); err != nil {
			return result{}, err
		}
		return result{201, recipientCreated{RecipientID: id, Version: version, Status: "pending_validation"}}, nil
	})
}

// verifyRecipient is the checker step for bank details: a different person from the one who
// entered them confirms them.
func (s *Server) verifyRecipient(w http.ResponseWriter, r *http.Request) {
	p, err := require(r, auth.FinanceApprover)
	if err != nil {
		s.fail(w, err)
		return
	}
	id := chi.URLParam(r, "id")
	s.idempotent(w, r, p, "recipients.verify", canonicalHash(id), func(ctx context.Context, tx pgx.Tx) (result, error) {
		var createdBy, status string
		err := tx.QueryRow(ctx, `SELECT created_by, status FROM recipients WHERE id = $1 AND tenant_id = $2 FOR UPDATE`, id, p.Tenant).Scan(&createdBy, &status)
		if err != nil {
			return result{}, err
		}
		if createdBy == p.Subject {
			return result{}, errf(403, "self_verification", "bank details must be verified by someone other than their creator")
		}
		if status != "pending_validation" {
			return result{}, errf(409, "invalid_state", "recipient is "+status)
		}
		if _, err := tx.Exec(ctx, `UPDATE recipients SET status = 'verified', verified_by = $2, verified_at = now() WHERE id = $1`, id, p.Subject); err != nil {
			return result{}, err
		}
		if err := audit(ctx, tx, p, auditEntry{aggregateType: "recipient", aggregateID: id, action: "verified"}); err != nil {
			return result{}, err
		}
		return result{200, recipientCreated{RecipientID: id, Status: "verified"}}, nil
	})
}

func (s *Server) getRecipient(w http.ResponseWriter, r *http.Request) {
	p, err := require(r, viewers...)
	if err != nil {
		s.fail(w, err)
		return
	}
	var v recipientView
	err = s.DB.QueryRow(r.Context(), `SELECT r.id, w.external_worker_id, r.display_name, r.version, r.status, r.masked_account, r.provider_recipient_code
		FROM recipients r JOIN workers w ON w.id = r.worker_id WHERE r.id = $1 AND r.tenant_id = $2`, chi.URLParam(r, "id"), p.Tenant).
		Scan(&v.RecipientID, &v.ExternalWorkerID, &v.DisplayName, &v.Version, &v.Status, &v.MaskedAccount, &v.ProviderRecipientCode)
	if err != nil {
		s.fail(w, err)
		return
	}
	writeJSON(w, 200, v)
}

// viewers are the roles allowed to read finance data.
var viewers = []auth.Role{auth.FinanceViewer, auth.FinanceMaker, auth.FinanceApprover, auth.FinanceAdmin}
