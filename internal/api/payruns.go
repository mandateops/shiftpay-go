package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5"

	"github.com/mandateops/shiftpay-go/internal/auth"
	"github.com/mandateops/shiftpay-go/internal/domain"
	"github.com/mandateops/shiftpay-go/internal/ledger"
	"github.com/mandateops/shiftpay-go/internal/money"
	"github.com/mandateops/shiftpay-go/internal/payout"
)

// maxItems is the largest pay run one request may create.
const maxItems = 1000

type payRunItemRequest struct {
	ExternalWorkerID string `json:"externalWorkerId"`
	RecipientID      string `json:"recipientId"`
	AmountMinor      string `json:"amountMinor"`
	EarningReference string `json:"earningReference"`
}

type payRunRequest struct {
	ExternalBatchID string              `json:"externalBatchId"`
	Currency        string              `json:"currency"`
	Items           []payRunItemRequest `json:"items"`
}

type payRunSummary struct {
	PayRunID     string `json:"payRunId"`
	State        string `json:"state"`
	Count        int    `json:"count,omitempty"`
	TotalMinor   string `json:"totalMinor,omitempty"`
	ManifestHash string `json:"manifestHash,omitempty"`
}

// parsedItems validates every item once, at the boundary, and returns amounts and their total.
func (req payRunRequest) parsedItems() ([]int64, int64, error) {
	if !externalID.MatchString(req.ExternalBatchID) || req.Currency != ledger.Currency || len(req.Items) == 0 || len(req.Items) > maxItems {
		return nil, 0, errf(422, "invalid_pay_run", fmt.Sprintf("externalBatchId, currency ZAR and 1-%d items required", maxItems))
	}
	amounts := make([]int64, len(req.Items))
	seen := make(map[string]bool, len(req.Items))
	var total int64
	for i, it := range req.Items {
		a, err := money.ParseMinor(it.AmountMinor)
		if err != nil || !externalID.MatchString(it.EarningReference) || it.RecipientID == "" || !externalID.MatchString(it.ExternalWorkerID) {
			return nil, 0, errf(422, "invalid_item", fmt.Sprintf("item %d: externalWorkerId, recipientId, earningReference and positive amountMinor required", i))
		}
		if seen[it.EarningReference] {
			return nil, 0, errf(422, "duplicate_earning_reference", it.EarningReference)
		}
		seen[it.EarningReference] = true
		amounts[i] = a
		if total, err = money.Add(total, a); err != nil {
			return nil, 0, errf(422, "amount_overflow", "total overflows")
		}
	}
	return amounts, total, nil
}

func (s *Server) createPayRun(w http.ResponseWriter, r *http.Request) {
	p, err := require(r, auth.FinanceMaker)
	if err != nil {
		s.fail(w, err)
		return
	}
	var req payRunRequest
	if _, err := decode(r, &req); err != nil {
		s.fail(w, err)
		return
	}
	amounts, total, err := req.parsedItems()
	if err != nil {
		s.fail(w, err)
		return
	}
	reqHash := canonicalHash(req)
	s.idempotent(w, r, p, "pay_runs.create", reqHash, func(ctx context.Context, tx pgx.Tx) (result, error) {
		// externalBatchId is a second natural key: the same batch with the same body is the same run.
		var existing payRunSummary
		var existingHash string
		err := tx.QueryRow(ctx, `SELECT id, request_hash, state, item_count FROM pay_runs WHERE tenant_id = $1 AND external_batch_id = $2`,
			p.Tenant, req.ExternalBatchID).Scan(&existing.PayRunID, &existingHash, &existing.State, &existing.Count)
		switch {
		case err == nil && existingHash == reqHash:
			existing.TotalMinor = money.Format(total)
			return result{201, existing}, nil
		case err == nil:
			return result{}, errf(409, "batch_conflict", "externalBatchId already used with different contents")
		case !errors.Is(err, pgx.ErrNoRows):
			return result{}, err
		}
		runID := domain.NewID("run")
		if _, err := tx.Exec(ctx, `INSERT INTO pay_runs (id, tenant_id, external_batch_id, request_hash, currency, total_minor, item_count, state, created_by)
			VALUES ($1, $2, $3, $4, 'ZAR', $5, $6, 'draft', $7)`, runID, p.Tenant, req.ExternalBatchID, reqHash, total, len(req.Items), p.Subject); err != nil {
			return result{}, err
		}
		for i, it := range req.Items {
			tag, err := tx.Exec(ctx, `INSERT INTO pay_run_items (id, run_id, tenant_id, worker_id, recipient_id, amount_minor, earning_ref)
				SELECT $1, $2, $3, w.id, r.id, $6, $7 FROM recipients r JOIN workers w ON w.id = r.worker_id
				WHERE r.id = $4 AND r.tenant_id = $3 AND w.external_worker_id = $5`,
				domain.NewID("itm"), runID, p.Tenant, it.RecipientID, it.ExternalWorkerID, amounts[i], it.EarningReference)
			if err != nil {
				return result{}, err
			}
			if tag.RowsAffected() != 1 {
				return result{}, errf(422, "unknown_recipient", fmt.Sprintf("item %d: recipient does not belong to that worker in this tenant", i))
			}
		}
		if err := audit(ctx, tx, p, auditEntry{aggregateType: "pay_run", aggregateID: runID, action: "created"}); err != nil {
			return result{}, err
		}
		return result{201, payRunSummary{PayRunID: runID, State: "draft", Count: len(req.Items), TotalMinor: money.Format(total)}}, nil
	})
}

type runRow struct {
	ID, State, CreatedBy      string
	SubmittedBy, ManifestHash *string
	Total                     int64
	Count, Version            int
}

func lockRun(ctx context.Context, tx pgx.Tx, tenant, id string) (runRow, error) {
	var rr runRow
	err := tx.QueryRow(ctx, `SELECT id, state, created_by, submitted_by, manifest_hash, total_minor, item_count, version
		FROM pay_runs WHERE id = $1 AND tenant_id = $2 FOR UPDATE`, id, tenant).
		Scan(&rr.ID, &rr.State, &rr.CreatedBy, &rr.SubmittedBy, &rr.ManifestHash, &rr.Total, &rr.Count, &rr.Version)
	return rr, err
}

// transition is one pay-run state change with the columns it sets.
type transition struct {
	to     domain.RunState
	reason string
	column string // optional column set to value, e.g. "submitted_by"
	value  string
}

func moveRun(ctx context.Context, tx pgx.Tx, p auth.Principal, rr runRow, t transition) error {
	if !domain.CanTransition(domain.RunState(rr.State), t.to) {
		return errf(409, "invalid_state", fmt.Sprintf("cannot move pay run from %s to %s", rr.State, t.to))
	}
	q := `UPDATE pay_runs SET state = $1, version = version + 1 WHERE id = $2 AND version = $3`
	args := []any{string(t.to), rr.ID, rr.Version}
	if t.column != "" {
		// column comes from a fixed set in this package, never from input.
		q = `UPDATE pay_runs SET state = $1, version = version + 1, ` + t.column + ` = $4 WHERE id = $2 AND version = $3`
		args = append(args, t.value)
	}
	tag, err := tx.Exec(ctx, q, args...)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return errf(409, "version_conflict", "pay run changed concurrently")
	}
	return audit(ctx, tx, p, auditEntry{aggregateType: "pay_run", aggregateID: rr.ID, action: string(t.to), reason: t.reason})
}

// manifestItem extends the hashed terms with what dispatch needs.
type manifestItem struct {
	domain.ManifestItem
	ItemID        string
	RecipientCode string
}

type manifestCheck struct {
	hash   string
	items  []manifestItem
	issues []validationIssue
}

type validationIssue struct {
	EarningReference string `json:"earningReference"`
	Issue            string `json:"issue"`
}

// readManifest loads the run's items with their recipient versions and reports every item whose
// recipient is not verified, or whose verified version differs from the one frozen at validation.
func readManifest(ctx context.Context, tx pgx.Tx, runID string) (manifestCheck, error) {
	rows, err := tx.Query(ctx, `SELECT i.id, i.earning_ref, w.external_worker_id, r.id, r.version, r.bank_fingerprint, i.amount_minor,
		r.status, i.recipient_version, r.provider_recipient_code
		FROM pay_run_items i JOIN recipients r ON r.id = i.recipient_id JOIN workers w ON w.id = i.worker_id WHERE i.run_id = $1`, runID)
	if err != nil {
		return manifestCheck{}, err
	}
	defer rows.Close()
	var mc manifestCheck
	var hashed []domain.ManifestItem
	for rows.Next() {
		var it manifestItem
		var status string
		var pinned *int
		if err := rows.Scan(&it.ItemID, &it.EarningRef, &it.ExternalWorkerID, &it.RecipientID, &it.RecipientVersion, &it.BankFingerprint,
			&it.AmountMinor, &status, &pinned, &it.RecipientCode); err != nil {
			return manifestCheck{}, err
		}
		if status != "verified" {
			mc.issues = append(mc.issues, validationIssue{it.EarningRef, "recipient_" + status})
		}
		if pinned != nil && *pinned != it.RecipientVersion {
			mc.issues = append(mc.issues, validationIssue{it.EarningRef, "recipient_version_changed"})
		}
		mc.items = append(mc.items, it)
		hashed = append(hashed, it.ManifestItem)
	}
	if err := rows.Err(); err != nil {
		return manifestCheck{}, err
	}
	// The hash binds the run ID, so two runs with identical items never share an approval.
	mc.hash = domain.ManifestHash(runID, ledger.Currency, hashed)
	return mc, nil
}

// requireUnchanged fails unless the run's items still match the hash frozen at validation.
func requireUnchanged(rr runRow, mc manifestCheck) error {
	if len(mc.issues) > 0 || rr.ManifestHash == nil || *rr.ManifestHash != mc.hash {
		return &apiError{Status: 409, Code: "manifest_changed", Detail: "recipient data changed since validation; revalidate and re-approve",
			Extra: map[string]any{"issues": mc.issues}}
	}
	return nil
}

func (s *Server) validatePayRun(w http.ResponseWriter, r *http.Request) {
	s.runCommand(w, r, runCommand{family: "pay_runs.validate", roles: []auth.Role{auth.FinanceMaker},
		run: func(ctx context.Context, tx pgx.Tx, p auth.Principal, rr runRow) (result, error) {
			mc, err := readManifest(ctx, tx, rr.ID)
			if err != nil {
				return result{}, err
			}
			if len(mc.issues) > 0 {
				return result{}, &apiError{Status: 422, Code: "validation_failed", Detail: "pay run has invalid items", Extra: map[string]any{"issues": mc.issues}}
			}
			if _, err := tx.Exec(ctx, `UPDATE pay_run_items i SET recipient_version = r.version FROM recipients r WHERE r.id = i.recipient_id AND i.run_id = $1`, rr.ID); err != nil {
				return result{}, err
			}
			if err := moveRun(ctx, tx, p, rr, transition{to: domain.RunValidated, column: "manifest_hash", value: mc.hash}); err != nil {
				return result{}, err
			}
			return result{200, payRunSummary{PayRunID: rr.ID, State: string(domain.RunValidated), ManifestHash: mc.hash}}, nil
		}})
}

func (s *Server) submitPayRun(w http.ResponseWriter, r *http.Request) {
	s.runCommand(w, r, runCommand{family: "pay_runs.submit", roles: []auth.Role{auth.FinanceMaker},
		run: func(ctx context.Context, tx pgx.Tx, p auth.Principal, rr runRow) (result, error) {
			mc, err := readManifest(ctx, tx, rr.ID)
			if err != nil {
				return result{}, err
			}
			if err := requireUnchanged(rr, mc); err != nil {
				return result{}, err
			}
			if err := moveRun(ctx, tx, p, rr, transition{to: domain.RunPendingApproval, column: "submitted_by", value: p.Subject}); err != nil {
				return result{}, err
			}
			return result{200, payRunSummary{PayRunID: rr.ID, State: string(domain.RunPendingApproval), ManifestHash: mc.hash}}, nil
		}})
}

type approveRequest struct {
	ManifestHash   string `json:"manifestHash"`
	ApprovalReason string `json:"approvalReason"`
}

type approvalResponse struct {
	PayRunID          string `json:"payRunId"`
	State             string `json:"state"`
	Approvals         int    `json:"approvals"`
	ApprovalsRequired int    `json:"approvalsRequired"`
}

func (s *Server) approvePayRun(w http.ResponseWriter, r *http.Request) {
	var req approveRequest
	if _, err := decode(r, &req); err != nil {
		s.fail(w, err)
		return
	}
	if req.ManifestHash == "" || req.ApprovalReason == "" || len(req.ApprovalReason) > 500 {
		s.fail(w, errf(422, "invalid_approval", "manifestHash and approvalReason (at most 500 characters) required"))
		return
	}
	s.runCommand(w, r, runCommand{family: "pay_runs.approve", roles: []auth.Role{auth.FinanceApprover}, body: req,
		run: func(ctx context.Context, tx pgx.Tx, p auth.Principal, rr runRow) (result, error) {
			if rr.State != string(domain.RunPendingApproval) {
				return result{}, errf(409, "invalid_state", "pay run is not pending approval")
			}
			if p.Subject == rr.CreatedBy || (rr.SubmittedBy != nil && p.Subject == *rr.SubmittedBy) {
				return result{}, errf(403, "self_approval", "approver must differ from creator and submitter")
			}
			mc, err := readManifest(ctx, tx, rr.ID)
			if err != nil {
				return result{}, err
			}
			if err := requireUnchanged(rr, mc); err != nil {
				return result{}, err
			}
			if req.ManifestHash != mc.hash {
				return result{}, errf(409, "manifest_mismatch", "approval names a different manifest")
			}
			if _, err := tx.Exec(ctx, `INSERT INTO pay_run_approvals (run_id, approver_id, manifest_hash, reason) VALUES ($1, $2, $3, $4)
				ON CONFLICT (run_id, approver_id) DO NOTHING`, rr.ID, p.Subject, mc.hash, req.ApprovalReason); err != nil {
				return result{}, err
			}
			var approvals int
			if err := tx.QueryRow(ctx, `SELECT count(*) FROM pay_run_approvals WHERE run_id = $1 AND manifest_hash = $2`, rr.ID, mc.hash).Scan(&approvals); err != nil {
				return result{}, err
			}
			needed := 1
			if s.Cfg.TwoPersonThresholdMinor > 0 && rr.Total > s.Cfg.TwoPersonThresholdMinor {
				needed = 2
			}
			resp := approvalResponse{PayRunID: rr.ID, State: string(domain.RunPendingApproval), Approvals: approvals, ApprovalsRequired: needed}
			if approvals < needed {
				return result{202, resp}, nil
			}
			if err := moveRun(ctx, tx, p, rr, transition{to: domain.RunApproved, reason: req.ApprovalReason, column: "approved_by", value: p.Subject}); err != nil {
				return result{}, err
			}
			if _, err := tx.Exec(ctx, `UPDATE pay_runs SET approved_at = now() WHERE id = $1`, rr.ID); err != nil {
				return result{}, err
			}
			resp.State = string(domain.RunApproved)
			return result{202, resp}, nil
		}})
}

type dispatchResponse struct {
	PayRunID string `json:"payRunId"`
	State    string `json:"state"`
	Queued   int    `json:"queued"`
}

// dispatchPayRun reserves every item's amount in its own reserve account and queues one submission
// per payout, in one transaction. Dispatching a dispatched run returns its result again.
func (s *Server) dispatchPayRun(w http.ResponseWriter, r *http.Request) {
	s.runCommand(w, r, runCommand{family: "pay_runs.dispatch", roles: []auth.Role{auth.FinanceAdmin, auth.ServiceWorker},
		run: func(ctx context.Context, tx pgx.Tx, p auth.Principal, rr runRow) (result, error) {
			if rr.State == string(domain.RunDispatched) {
				return result{202, dispatchResponse{PayRunID: rr.ID, State: rr.State, Queued: rr.Count}}, nil
			}
			if rr.State != string(domain.RunApproved) {
				return result{}, errf(409, "invalid_state", "pay run is not approved")
			}
			mc, err := readManifest(ctx, tx, rr.ID)
			if err != nil {
				return result{}, err
			}
			if err := requireUnchanged(rr, mc); err != nil {
				return result{}, err
			}
			available, err := ledger.LockAvailable(ctx, tx, p.Tenant)
			if err != nil {
				return result{}, err
			}
			if available < rr.Total {
				return result{}, &apiError{Status: 422, Code: "insufficient_funds", Detail: "available balance below pay run total",
					Extra: map[string]any{"availableMinor": money.Format(available), "requiredMinor": money.Format(rr.Total)}}
			}
			for _, it := range mc.items {
				if err := queuePayout(ctx, tx, p.Tenant, rr.ID, it); err != nil {
					return result{}, err
				}
			}
			if err := moveRun(ctx, tx, p, rr, transition{to: domain.RunDispatched, column: "dispatched_by", value: p.Subject}); err != nil {
				return result{}, err
			}
			return result{202, dispatchResponse{PayRunID: rr.ID, State: string(domain.RunDispatched), Queued: len(mc.items)}}, nil
		}})
}

func queuePayout(ctx context.Context, tx pgx.Tx, tenant, runID string, it manifestItem) error {
	po := payout.Payout{ID: domain.NewID("pay"), Tenant: tenant, Recipient: it.RecipientCode, AmountMinor: it.AmountMinor}
	// The provider reference is fixed here and sent on every attempt. Lowercase slug: Paystack's format.
	po.Reference = "sp-" + po.ID[len("pay_"):]
	if _, err := tx.Exec(ctx, `INSERT INTO payouts (id, tenant_id, run_id, item_id, recipient_code, provider_reference, amount_minor, state)
		VALUES ($1, $2, $3, $4, $5, $6, $7, 'queued')`, po.ID, tenant, runID, it.ItemID, po.Recipient, po.Reference, po.AmountMinor); err != nil {
		return err
	}
	if err := ledger.Reserve(ctx, tx, tenant, po.ID, po.AmountMinor); err != nil {
		return err
	}
	if err := payout.Created(ctx, tx, po); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, `INSERT INTO outbox (payout_id, tenant_id) VALUES ($1, $2)`, po.ID, tenant)
	return err
}

// runCommand is a state-changing command on one pay run.
type runCommand struct {
	family string
	roles  []auth.Role
	body   any
	run    func(ctx context.Context, tx pgx.Tx, p auth.Principal, rr runRow) (result, error)
}

// runCommand authorises, makes the command idempotent and locks the run before calling c.run.
func (s *Server) runCommand(w http.ResponseWriter, r *http.Request, c runCommand) {
	p, err := require(r, c.roles...)
	if err != nil {
		s.fail(w, err)
		return
	}
	id := chi.URLParam(r, "id")
	s.idempotent(w, r, p, c.family, canonicalHash([]any{id, c.body}), func(ctx context.Context, tx pgx.Tx) (result, error) {
		rr, err := lockRun(ctx, tx, p.Tenant, id)
		if err != nil {
			return result{}, err
		}
		return c.run(ctx, tx, p, rr)
	})
}
