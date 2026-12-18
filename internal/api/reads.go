package api

import (
	"context"
	"encoding/json"
	"net/http"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5"

	"github.com/mandateops/shiftpay-go/internal/auth"
	"github.com/mandateops/shiftpay-go/internal/domain"
	"github.com/mandateops/shiftpay-go/internal/ledger"
	"github.com/mandateops/shiftpay-go/internal/money"
	"github.com/mandateops/shiftpay-go/internal/payout"
)

type stateTotal struct {
	Count      int64  `json:"count"`
	TotalMinor string `json:"totalMinor"`
}

type payRunView struct {
	PayRunID        string                `json:"payRunId"`
	ExternalBatchID string                `json:"externalBatchId"`
	State           string                `json:"state"`
	Processing      string                `json:"processing"`
	Currency        string                `json:"currency"`
	Count           int                   `json:"count"`
	TotalMinor      string                `json:"totalMinor"`
	ManifestHash    *string               `json:"manifestHash"`
	Version         int                   `json:"version"`
	Payouts         map[string]stateTotal `json:"payouts"`
}

// processing summarises dispatched payouts: "processing" until any settles, "partially_processed"
// while some are open, "completed" once none is. Review-required payouts keep a run open.
func processing(state string, payouts map[string]stateTotal, count int) string {
	if state != string(domain.RunDispatched) {
		return "not_dispatched"
	}
	var settled int64
	for st, t := range payouts {
		if payout.State(st).Terminal() && payout.State(st) != payout.ReviewRequired {
			settled += t.Count
		}
	}
	switch {
	case settled == int64(count):
		return "completed"
	case settled > 0:
		return "partially_processed"
	}
	return "processing"
}

func (s *Server) getPayRun(w http.ResponseWriter, r *http.Request) {
	p, err := require(r, viewers...)
	if err != nil {
		s.fail(w, err)
		return
	}
	ctx := r.Context()
	var v payRunView
	var total int64
	err = s.DB.QueryRow(ctx, `SELECT id, external_batch_id, state, currency, item_count, total_minor, manifest_hash, version
		FROM pay_runs WHERE id = $1 AND tenant_id = $2`, chi.URLParam(r, "id"), p.Tenant).
		Scan(&v.PayRunID, &v.ExternalBatchID, &v.State, &v.Currency, &v.Count, &total, &v.ManifestHash, &v.Version)
	if err != nil {
		s.fail(w, err)
		return
	}
	v.TotalMinor = money.Format(total)
	if v.Payouts, err = s.payoutTotals(ctx, v.PayRunID); err != nil {
		s.fail(w, err)
		return
	}
	v.Processing = processing(v.State, v.Payouts, v.Count)
	writeJSON(w, 200, v)
}

type itemView struct {
	ItemID            string  `json:"itemId"`
	EarningReference  string  `json:"earningReference"`
	ExternalWorkerID  string  `json:"externalWorkerId"`
	RecipientID       string  `json:"recipientId"`
	RecipientVersion  *int    `json:"recipientVersion"`
	AmountMinor       string  `json:"amountMinor"`
	PayoutID          *string `json:"payoutId"`
	PayoutState       *string `json:"payoutState"`
	ProviderReference *string `json:"providerReference"`
}

type itemPage struct {
	Items      []itemView `json:"items"`
	NextCursor *string    `json:"nextCursor"`
}

// pageSize bounds one page of items.
const pageSize = 100

func (s *Server) listItems(w http.ResponseWriter, r *http.Request) {
	p, err := require(r, viewers...)
	if err != nil {
		s.fail(w, err)
		return
	}
	rows, err := s.DB.Query(r.Context(), `SELECT i.id, i.earning_ref, w.external_worker_id, i.recipient_id, i.recipient_version, i.amount_minor,
		po.id, po.state, po.provider_reference
		FROM pay_run_items i JOIN workers w ON w.id = i.worker_id LEFT JOIN payouts po ON po.item_id = i.id
		WHERE i.run_id = $1 AND i.tenant_id = $2 AND i.id > $3 ORDER BY i.id LIMIT $4`,
		chi.URLParam(r, "id"), p.Tenant, r.URL.Query().Get("cursor"), pageSize+1)
	if err != nil {
		s.fail(w, err)
		return
	}
	page := itemPage{Items: []itemView{}}
	for rows.Next() {
		var v itemView
		var amount int64
		if err := rows.Scan(&v.ItemID, &v.EarningReference, &v.ExternalWorkerID, &v.RecipientID, &v.RecipientVersion, &amount,
			&v.PayoutID, &v.PayoutState, &v.ProviderReference); err != nil {
			rows.Close()
			s.fail(w, err)
			return
		}
		v.AmountMinor = money.Format(amount)
		page.Items = append(page.Items, v)
	}
	rows.Close()
	if len(page.Items) > pageSize {
		page.Items = page.Items[:pageSize]
		page.NextCursor = &page.Items[pageSize-1].ItemID
	}
	writeJSON(w, 200, page)
}

// maxHistoryEvents is the most events one history read returns; more marks the read incomplete.
const maxHistoryEvents = 200

type historyEvent struct {
	Seq         int64           `json:"seq"`
	Kind        string          `json:"kind"`
	Attempt     *int            `json:"attempt"`
	Key         *string         `json:"key"`
	SentTerms   json.RawMessage `json:"sentTerms"`
	Result      *string         `json:"result"`
	EndedBy     *string         `json:"endedBy"`
	EffectID    *string         `json:"effectId"`
	AmountMinor *string         `json:"amountMinor"`
}

// payoutHistoryView is ShiftPay's own record of one payout: its frozen instruction and every
// event in commit order. Audit adapters map it; nothing here is shaped for a particular auditor.
type payoutHistoryView struct {
	PayoutID          string         `json:"payoutId"`
	TenantID          string         `json:"tenantId"`
	PayRunID          string         `json:"payRunId"`
	ExternalBatchID   string         `json:"externalBatchId"`
	DispatchedBy      string         `json:"dispatchedBy"`
	EarningReference  string         `json:"earningReference"`
	RecipientCode     string         `json:"recipientCode"`
	FundingAccount    string         `json:"fundingAccount"`
	Currency          string         `json:"currency"`
	AmountMinor       string         `json:"amountMinor"`
	ProviderReference string         `json:"providerReference"`
	State             string         `json:"state"`
	Attempts          int            `json:"attempts"`
	TransferCode      *string        `json:"transferCode"`
	Complete          bool           `json:"complete"`
	Events            []historyEvent `json:"events"`
}

// readOnly runs fn in a REPEATABLE READ, read-only transaction so every statement in it sees one
// snapshot.
func (s *Server) readOnly(ctx context.Context, fn func(pgx.Tx) error) error {
	return pgx.BeginTxFunc(ctx, s.DB, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, fn)
}

// payoutHistory and payoutCapacity take a payout ID or its provider reference in {id}.
func (s *Server) payoutHistory(w http.ResponseWriter, r *http.Request) {
	p, err := require(r, auth.AuditViewer, auth.FinanceViewer)
	if err != nil {
		s.fail(w, err)
		return
	}
	ctx := r.Context()
	var v payoutHistoryView
	err = s.readOnly(ctx, func(tx pgx.Tx) error {
		var amount int64
		if err := tx.QueryRow(ctx, `SELECT po.id, po.tenant_id, pr.id, pr.external_batch_id, pr.dispatched_by, i.earning_ref, po.recipient_code,
			po.provider_reference, po.amount_minor, po.state, po.attempts, po.provider_transfer_code
			FROM payouts po JOIN pay_runs pr ON pr.id = po.run_id JOIN pay_run_items i ON i.id = po.item_id
			WHERE (po.id = $1 OR po.provider_reference = $1) AND po.tenant_id = $2`, chi.URLParam(r, "id"), p.Tenant).
			Scan(&v.PayoutID, &v.TenantID, &v.PayRunID, &v.ExternalBatchID, &v.DispatchedBy, &v.EarningReference, &v.RecipientCode,
				&v.ProviderReference, &amount, &v.State, &v.Attempts, &v.TransferCode); err != nil {
			return err
		}
		v.AmountMinor, v.Currency, v.FundingAccount = money.Format(amount), ledger.Currency, ledger.AvailableAccountName
		rows, err := tx.Query(ctx, `SELECT seq, kind, attempt, provider_key, sent_terms, result, ended_by, effect_id, amount_minor
			FROM payout_events WHERE payout_id = $1 ORDER BY seq LIMIT $2`, v.PayoutID, maxHistoryEvents+1)
		if err != nil {
			return err
		}
		v.Events, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (historyEvent, error) {
			var e historyEvent
			var amt *int64
			err := row.Scan(&e.Seq, &e.Kind, &e.Attempt, &e.Key, &e.SentTerms, &e.Result, &e.EndedBy, &e.EffectID, &amt)
			if amt != nil {
				e.AmountMinor = ptrTo(money.Format(*amt))
			}
			return e, err
		})
		return err
	})
	if err != nil {
		s.fail(w, err)
		return
	}
	v.Complete = len(v.Events) <= maxHistoryEvents
	if !v.Complete {
		v.Events = v.Events[:maxHistoryEvents]
	}
	writeJSON(w, 200, v)
}

func ptrTo[T any](v T) *T { return &v }

// capacityView is one payout's three stocks from a single statement. The scope is exactly one
// payout: its authorised amount is either still available to it, held for it, or spent by it.
type capacityView struct {
	PayoutID       string `json:"payoutId"`
	PayoutsInScope int    `json:"payoutsInScope"`
	LimitMinor     string `json:"limitMinor"`
	AvailableMinor string `json:"availableMinor"`
	CommittedMinor string `json:"committedMinor"`
	ConsumedMinor  string `json:"consumedMinor"`
}

func (s *Server) payoutCapacity(w http.ResponseWriter, r *http.Request) {
	p, err := require(r, auth.AuditViewer, auth.FinanceViewer)
	if err != nil {
		s.fail(w, err)
		return
	}
	ctx := r.Context()
	id := chi.URLParam(r, "id")
	var amount int64
	var stocks ledger.PayoutStocks
	err = s.readOnly(ctx, func(tx pgx.Tx) error {
		if err := tx.QueryRow(ctx, `SELECT id, amount_minor FROM payouts WHERE (id = $1 OR provider_reference = $1) AND tenant_id = $2`,
			id, p.Tenant).Scan(&id, &amount); err != nil {
			return err
		}
		var err error
		stocks, err = ledger.ReadPayoutStocks(ctx, tx, p.Tenant, id)
		return err
	})
	if err != nil {
		s.fail(w, err)
		return
	}
	writeJSON(w, 200, capacityView{PayoutID: id, PayoutsInScope: 1, LimitMinor: money.Format(amount),
		AvailableMinor: money.Format(amount - stocks.Committed - stocks.Consumed),
		CommittedMinor: money.Format(stocks.Committed), ConsumedMinor: money.Format(stocks.Consumed)})
}

type reconciliationView struct {
	ReconciliationRunID string                `json:"reconciliationRunId"`
	PayRunID            string                `json:"payRunId"`
	RequestedAt         string                `json:"requestedAt"`
	Scheduled           int                   `json:"scheduled"`
	Payouts             map[string]stateTotal `json:"payouts"`
	Unresolved          int64                 `json:"unresolved"`
}

// reconcilePayRun makes every unresolved payout in the run due for a provider read now. It never
// resends a transfer itself: the worker decides that from what the provider reports.
func (s *Server) reconcilePayRun(w http.ResponseWriter, r *http.Request) {
	s.runCommand(w, r, runCommand{family: "pay_runs.reconcile", roles: []auth.Role{auth.FinanceAdmin},
		run: func(ctx context.Context, tx pgx.Tx, p auth.Principal, rr runRow) (result, error) {
			tag, err := tx.Exec(ctx, `UPDATE payouts SET next_check_at = now() WHERE run_id = $1 AND state IN ('outcome_unknown', 'provider_pending')`, rr.ID)
			if err != nil {
				return result{}, err
			}
			id := domain.NewID("rec")
			if _, err := tx.Exec(ctx, `INSERT INTO reconciliation_runs (id, tenant_id, run_id, requested_by, scheduled) VALUES ($1, $2, $3, $4, $5)`,
				id, p.Tenant, rr.ID, p.Subject, tag.RowsAffected()); err != nil {
				return result{}, err
			}
			if err := audit(ctx, tx, p, auditEntry{aggregateType: "pay_run", aggregateID: rr.ID, action: "reconcile_requested"}); err != nil {
				return result{}, err
			}
			return result{202, reconciliationView{ReconciliationRunID: id, PayRunID: rr.ID, Scheduled: int(tag.RowsAffected())}}, nil
		}})
}

func (s *Server) getReconciliation(w http.ResponseWriter, r *http.Request) {
	p, err := require(r, viewers...)
	if err != nil {
		s.fail(w, err)
		return
	}
	ctx := r.Context()
	var v reconciliationView
	err = s.DB.QueryRow(ctx, `SELECT id, run_id, to_char(requested_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS"Z"'), scheduled
		FROM reconciliation_runs WHERE id = $1 AND tenant_id = $2`, chi.URLParam(r, "id"), p.Tenant).Scan(&v.ReconciliationRunID, &v.PayRunID, &v.RequestedAt, &v.Scheduled)
	if err != nil {
		s.fail(w, err)
		return
	}
	if v.Payouts, err = s.payoutTotals(ctx, v.PayRunID); err != nil {
		s.fail(w, err)
		return
	}
	for st, t := range v.Payouts {
		if !payout.State(st).Terminal() || payout.State(st) == payout.ReviewRequired {
			v.Unresolved += t.Count
		}
	}
	writeJSON(w, 200, v)
}

// payoutTotals counts and sums a run's payouts by state.
func (s *Server) payoutTotals(ctx context.Context, runID string) (map[string]stateTotal, error) {
	rows, err := s.DB.Query(ctx, `SELECT state, count(*), sum(amount_minor) FROM payouts WHERE run_id = $1 GROUP BY state`, runID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]stateTotal{}
	for rows.Next() {
		var st string
		var n, sum int64
		if err := rows.Scan(&st, &n, &sum); err != nil {
			return nil, err
		}
		out[st] = stateTotal{Count: n, TotalMinor: money.Format(sum)}
	}
	return out, rows.Err()
}
