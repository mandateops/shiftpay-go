package api

import (
	"context"
	"net/http"

	"github.com/jackc/pgx/v5"

	"github.com/mandateops/shiftpay-go/internal/auth"
	"github.com/mandateops/shiftpay-go/internal/ledger"
	"github.com/mandateops/shiftpay-go/internal/money"
)

type depositRequest struct {
	Currency    string `json:"currency"`
	AmountMinor string `json:"amountMinor"`
	Reference   string `json:"reference"`
}

type depositResponse struct {
	Reference   string `json:"reference"`
	AmountMinor string `json:"amountMinor"`
}

// createDeposit records funds the tenant placed with ShiftPay. In a live deployment this is fed by
// bank-statement reconciliation; here a finance admin records it for sandbox and synthetic runs.
func (s *Server) createDeposit(w http.ResponseWriter, r *http.Request) {
	if !s.Cfg.ManualDeposits {
		s.fail(w, errf(404, "not_found", "manual deposits are disabled"))
		return
	}
	p, err := require(r, auth.FinanceAdmin)
	if err != nil {
		s.fail(w, err)
		return
	}
	var req depositRequest
	if _, err := decode(r, &req); err != nil {
		s.fail(w, err)
		return
	}
	amount, err := money.ParseMinor(req.AmountMinor)
	if err != nil || req.Currency != ledger.Currency || req.Reference == "" || len(req.Reference) > 128 {
		s.fail(w, errf(422, "invalid_deposit", "ZAR currency, positive amountMinor and a reference of at most 128 characters required"))
		return
	}
	s.idempotent(w, r, p, "funding.deposit", canonicalHash(req), func(ctx context.Context, tx pgx.Tx) (result, error) {
		posted, err := ledger.Deposit(ctx, tx, p.Tenant, req.Reference, amount)
		if err != nil {
			return result{}, err
		}
		if !posted {
			return result{}, errf(409, "duplicate_deposit", "deposit reference already recorded")
		}
		if err := audit(ctx, tx, p, auditEntry{aggregateType: "deposit", aggregateID: req.Reference, action: "recorded"}); err != nil {
			return result{}, err
		}
		return result{201, depositResponse{Reference: req.Reference, AmountMinor: money.Format(amount)}}, nil
	})
}
