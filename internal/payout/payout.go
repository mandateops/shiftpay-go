// Package payout owns the payout lifecycle: every state change, its history event and its ledger
// posting happen here, inside the caller's transaction and under the payout's row lock.
package payout

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/mandateops/shiftpay-go/internal/ledger"
	"github.com/mandateops/shiftpay-go/internal/paystack"
)

// State is a payout's business state.
type State string

const (
	Queued          State = "queued"
	Submitting      State = "submitting"
	ProviderPending State = "provider_pending"
	OutcomeUnknown  State = "outcome_unknown"
	Succeeded       State = "succeeded"
	Failed          State = "failed"
	Reversed        State = "reversed"
	ReviewRequired  State = "review_required"
)

// Terminal reports whether no automatic transition leaves s.
func (s State) Terminal() bool {
	return s == Succeeded || s == Failed || s == Reversed || s == ReviewRequired
}

// Payout is a locked payout row.
type Payout struct {
	ID           string
	Tenant       string
	Reference    string
	Recipient    string
	AmountMinor  int64
	State        State
	Attempts     int
	Checks       int
	TransferCode *string
}

// Transfer is the payout's immutable provider request.
func (p Payout) Transfer() paystack.Transfer {
	return paystack.Transfer{Reference: p.Reference, RecipientCode: p.Recipient, AmountMinor: p.AmountMinor,
		Currency: ledger.Currency, Reason: "ShiftPay earnings"}
}

// Lock reads and row-locks one payout.
func Lock(ctx context.Context, tx pgx.Tx, id string) (Payout, error) {
	var p Payout
	err := tx.QueryRow(ctx, `SELECT id, tenant_id, provider_reference, recipient_code, amount_minor, state, attempts, checks, provider_transfer_code
		FROM payouts WHERE id = $1 FOR UPDATE`, id).
		Scan(&p.ID, &p.Tenant, &p.Reference, &p.Recipient, &p.AmountMinor, &p.State, &p.Attempts, &p.Checks, &p.TransferCode)
	return p, err
}

// LockByReference locks the payout carrying a provider reference.
func LockByReference(ctx context.Context, tx pgx.Tx, reference string) (Payout, error) {
	var id string
	if err := tx.QueryRow(ctx, `SELECT id FROM payouts WHERE provider_reference = $1`, reference).Scan(&id); err != nil {
		return Payout{}, err
	}
	return Lock(ctx, tx, id)
}

// event is one payout_events row.
type event struct {
	kind     string
	attempt  *int
	key      *string
	terms    any
	result   *string
	endedBy  *string
	effectID *string
	amount   *int64
}

func ptr[T any](v T) *T { return &v }

func appendEvent(ctx context.Context, tx pgx.Tx, payoutID string, e event) error {
	var terms []byte
	if e.terms != nil {
		var err error
		if terms, err = json.Marshal(e.terms); err != nil {
			return err
		}
	}
	_, err := tx.Exec(ctx, `INSERT INTO payout_events (payout_id, kind, attempt, provider_key, sent_terms, result, ended_by, effect_id, amount_minor)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)`, payoutID, e.kind, e.attempt, e.key, terms, e.result, e.endedBy, e.effectID, e.amount)
	return err
}

// Retry and check policy.
type Policy struct {
	// RetryDelay is how long a re-armed submission waits.
	RetryDelay time.Duration
	// CheckDelay is how long an unresolved payout waits before the next provider read.
	CheckDelay time.Duration
	// MaxAttempts and MaxChecks bound automatic work before a person must look.
	MaxAttempts int
	MaxChecks   int
}

// DefaultPolicy is used by the worker unless configured otherwise.
var DefaultPolicy = Policy{RetryDelay: 5 * time.Second, CheckDelay: 15 * time.Second, MaxAttempts: 5, MaxChecks: 20}

type update struct {
	state        State
	attempts     *int
	checks       *int
	transferCode *string
	status       *string
	nextCheckIn  *time.Duration // nil clears next_check_at
}

func save(ctx context.Context, tx pgx.Tx, p Payout, u update) error {
	var delaySecs *float64
	if u.nextCheckIn != nil {
		delaySecs = ptr(u.nextCheckIn.Seconds())
	}
	_, err := tx.Exec(ctx, `UPDATE payouts SET state = $2, attempts = coalesce($3, attempts), checks = coalesce($4, checks),
		provider_transfer_code = coalesce($5, provider_transfer_code), provider_status = coalesce($6, provider_status),
		next_check_at = CASE WHEN $7::float8 IS NULL THEN NULL ELSE now() + make_interval(secs => $7::float8) END, updated_at = now()
		WHERE id = $1`, p.ID, string(u.state), u.attempts, u.checks, u.transferCode, u.status, delaySecs)
	return err
}

func observe(ctx context.Context, tx pgx.Tx, p Payout, origin string, r paystack.Result) error {
	_, err := tx.Exec(ctx, `INSERT INTO provider_observations (payout_id, origin, provider_status, transfer_code) VALUES ($1, $2, $3, $4)`,
		p.ID, origin, r.Status, nullable(r.TransferCode))
	return err
}

func nullable(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

// Created records a new payout's reservation event. The ledger reservation is posted by the caller
// under its funds lock.
func Created(ctx context.Context, tx pgx.Tx, p Payout) error {
	return appendEvent(ctx, tx, p.ID, event{kind: "reserved", amount: ptr(p.AmountMinor)})
}

// SentTerms is what one attempt sent to Paystack, recorded before sending.
type SentTerms struct {
	Reference     string `json:"reference"`
	RecipientCode string `json:"recipientCode"`
	AmountMinor   string `json:"amountMinor"`
	Currency      string `json:"currency"`
}

// BeginAttempt moves a queued payout to submitting and records the attempt before anything is sent.
func BeginAttempt(ctx context.Context, tx pgx.Tx, p Payout) (int, error) {
	if p.State != Queued {
		return 0, fmt.Errorf("payout %s is %s, not queued", p.ID, p.State)
	}
	attempt := p.Attempts + 1
	t := p.Transfer()
	if err := appendEvent(ctx, tx, p.ID, event{kind: "submitted", attempt: &attempt, key: &p.Reference,
		terms: SentTerms{Reference: t.Reference, RecipientCode: t.RecipientCode, AmountMinor: fmt.Sprint(t.AmountMinor), Currency: t.Currency}}); err != nil {
		return 0, err
	}
	return attempt, save(ctx, tx, p, update{state: Submitting, attempts: &attempt})
}

// Recovered handles a payout found in submitting after its worker's lease expired: the attempt's
// outcome is unknown, so the amount stays held until the provider is read.
func Recovered(ctx context.Context, tx pgx.Tx, p Payout, pol Policy) error {
	if err := appendEvent(ctx, tx, p.ID, event{kind: "recovered", attempt: ptr(p.Attempts)}); err != nil {
		return err
	}
	// The dead worker's request may still be on the wire: wait a full check delay before reading.
	return save(ctx, tx, p, update{state: OutcomeUnknown, nextCheckIn: &pol.CheckDelay})
}

// RequeueDecision says whether the submission job must be re-armed after FinishAttempt.
type RequeueDecision bool

// FinishAttempt records how an attempt ended and applies it.
func FinishAttempt(ctx context.Context, tx pgx.Tx, p Payout, r paystack.Result, pol Policy) (RequeueDecision, error) {
	if p.State != Submitting {
		// Another actor resolved this payout while the request was in flight (a recovery or a
		// webhook). The reply still counts as evidence, but it moves nothing.
		return false, late(ctx, tx, p, r)
	}
	attempt := p.Attempts
	ended := string(r.EndedBy)
	switch r.Disposition {
	case paystack.Refused:
		if err := appendEvent(ctx, tx, p.ID, event{kind: "outcome", attempt: &attempt, result: ptr("rejected"), endedBy: &ended}); err != nil {
			return false, err
		}
		if r.Retryable && attempt < pol.MaxAttempts {
			return true, save(ctx, tx, p, update{state: Queued})
		}
		if r.Retryable {
			return false, save(ctx, tx, p, update{state: ReviewRequired})
		}
		// A refusal proves only that this request executed nothing. If an earlier attempt of the same
		// payout ended unknown, its transfer may still exist, so the amount stays held for a person.
		ambiguous, err := hadAmbiguousAttempt(ctx, tx, p.ID)
		if err != nil {
			return false, err
		}
		if ambiguous {
			return false, save(ctx, tx, p, update{state: ReviewRequired})
		}
		return false, fail(ctx, tx, p)
	case paystack.Accepted:
		if err := observe(ctx, tx, p, "submit", r); err != nil {
			return false, err
		}
		if r.Status == "success" {
			if err := appendEvent(ctx, tx, p.ID, event{kind: "outcome", attempt: &attempt, result: ptr("confirmed"), endedBy: &ended, effectID: &r.TransferCode}); err != nil {
				return false, err
			}
			return false, succeed(ctx, tx, p, r)
		}
		if err := appendEvent(ctx, tx, p.ID, event{kind: "outcome", attempt: &attempt, result: ptr("unknown"), endedBy: &ended, effectID: &r.TransferCode}); err != nil {
			return false, err
		}
		return false, applyStatus(ctx, tx, p, r, pol)
	default:
		if err := appendEvent(ctx, tx, p.ID, event{kind: "outcome", attempt: &attempt, result: ptr("unknown"), endedBy: &ended}); err != nil {
			return false, err
		}
		return false, save(ctx, tx, p, update{state: OutcomeUnknown, nextCheckIn: &pol.CheckDelay})
	}
}

// hadAmbiguousAttempt reports whether any attempt of the payout ended with an unknown outcome or was
// recovered after a crash.
func hadAmbiguousAttempt(ctx context.Context, tx pgx.Tx, payoutID string) (bool, error) {
	var found bool
	err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM payout_events WHERE payout_id = $1
		AND (kind = 'recovered' OR (kind = 'outcome' AND result = 'unknown')))`, payoutID).Scan(&found)
	return found, err
}

func late(ctx context.Context, tx pgx.Tx, p Payout, r paystack.Result) error {
	if r.Disposition != paystack.Accepted {
		return nil
	}
	if err := observe(ctx, tx, p, "submit", r); err != nil {
		return err
	}
	return appendEvent(ctx, tx, p.ID, event{kind: "late_outcome", attempt: ptr(p.Attempts), effectID: &r.TransferCode})
}

func succeed(ctx context.Context, tx pgx.Tx, p Payout, r paystack.Result) error {
	if err := ledger.Consume(ctx, tx, p.Tenant, p.ID, p.AmountMinor); err != nil {
		return err
	}
	if err := appendEvent(ctx, tx, p.ID, event{kind: "consumed", effectID: nullable(r.TransferCode), amount: ptr(p.AmountMinor)}); err != nil {
		return err
	}
	return save(ctx, tx, p, update{state: Succeeded, transferCode: nullable(r.TransferCode), status: ptr(r.Status)})
}

func fail(ctx context.Context, tx pgx.Tx, p Payout) error {
	if err := ledger.Release(ctx, tx, p.Tenant, p.ID, p.AmountMinor); err != nil {
		return err
	}
	if err := appendEvent(ctx, tx, p.ID, event{kind: "released", amount: ptr(p.AmountMinor)}); err != nil {
		return err
	}
	return save(ctx, tx, p, update{state: Failed})
}

// Observed applies a provider read (verify or webhook) to a payout. Transitions are monotonic:
// a status that contradicts a terminal state parks the payout for review instead of moving money.
func Observed(ctx context.Context, tx pgx.Tx, p Payout, origin string, r paystack.Result, pol Policy) error {
	if err := observe(ctx, tx, p, origin, r); err != nil {
		return err
	}
	if p.State == Submitting {
		// An attempt is in flight; its own reply or a lease recovery will settle it.
		return nil
	}
	if p.State == OutcomeUnknown || p.State == ProviderPending {
		if err := appendEvent(ctx, tx, p.ID, event{kind: "late_outcome", attempt: ptr(p.Attempts), effectID: nullable(r.TransferCode)}); err != nil {
			return err
		}
	}
	return applyStatus(ctx, tx, p, r, pol)
}

func applyStatus(ctx context.Context, tx pgx.Tx, p Payout, r paystack.Result, pol Policy) error {
	if p.State == ReviewRequired {
		// A person owns this payout now. Observations are recorded by the caller; nothing moves.
		return nil
	}
	switch r.Status {
	case "success":
		switch p.State {
		case Succeeded, Reversed:
			return nil
		case Failed:
			// The amount was released on a refusal, yet Paystack reports the money left. Hold it
			// again so available funds stop overstating what the tenant has; it may go negative.
			if err := ledger.Rehold(ctx, tx, p.Tenant, p.ID, p.AmountMinor); err != nil {
				return err
			}
			return save(ctx, tx, p, update{state: ReviewRequired, transferCode: nullable(r.TransferCode), status: ptr(r.Status)})
		}
		return succeed(ctx, tx, p, r)
	case "failed", "abandoned", "rejected":
		switch p.State {
		case Failed, Reversed:
			return nil
		case Succeeded:
			return save(ctx, tx, p, update{state: ReviewRequired, status: ptr(r.Status)})
		}
		return fail(ctx, tx, p)
	case "reversed":
		switch p.State {
		case Reversed:
			return nil
		case Succeeded:
			if err := ledger.Reverse(ctx, tx, p.Tenant, p.ID, p.AmountMinor); err != nil {
				return err
			}
			if err := appendEvent(ctx, tx, p.ID, event{kind: "reversed", amount: ptr(p.AmountMinor)}); err != nil {
				return err
			}
			return save(ctx, tx, p, update{state: Reversed, status: ptr(r.Status)})
		case Failed:
			return save(ctx, tx, p, update{state: ReviewRequired, status: ptr(r.Status)})
		}
		// Paid out and returned before we saw success: the net effect is a release.
		if err := ledger.Release(ctx, tx, p.Tenant, p.ID, p.AmountMinor); err != nil {
			return err
		}
		if err := appendEvent(ctx, tx, p.ID, event{kind: "released", amount: ptr(p.AmountMinor)}); err != nil {
			return err
		}
		return save(ctx, tx, p, update{state: Reversed, transferCode: nullable(r.TransferCode), status: ptr(r.Status)})
	default:
		if p.State.Terminal() {
			return nil
		}
		return save(ctx, tx, p, update{state: ProviderPending, transferCode: nullable(r.TransferCode), status: ptr(r.Status), nextCheckIn: &pol.CheckDelay})
	}
}

// NotFound handles a verification that found no transfer for an unresolved payout. Paystack
// refuses a reused reference, so resending the same reference cannot create a second transfer.
//
// Paystack may not show a just-created transfer at once, so one not-found read is not enough: the
// payout is resent only after notFoundReads consecutive reads spaced by CheckDelay. A payout Paystack
// had already acknowledged (provider_pending) that it now cannot find is a contradiction and counts
// as a failed check.
func NotFound(ctx context.Context, tx pgx.Tx, p Payout, pol Policy) (RequeueDecision, error) {
	if p.State != OutcomeUnknown {
		return false, CheckFailed(ctx, tx, p, pol)
	}
	checks := p.Checks + 1
	if checks < notFoundReads {
		return false, save(ctx, tx, p, update{state: p.State, checks: &checks, nextCheckIn: &pol.CheckDelay})
	}
	if p.Attempts >= pol.MaxAttempts {
		return false, save(ctx, tx, p, update{state: ReviewRequired, checks: &checks})
	}
	return true, save(ctx, tx, p, update{state: Queued, checks: ptr(0)})
}

// notFoundReads is how many consecutive not-found reads justify resending a reference.
const notFoundReads = 2

// CheckFailed records a provider read that produced no answer and backs off, parking the payout
// for review once MaxChecks is reached.
func CheckFailed(ctx context.Context, tx pgx.Tx, p Payout, pol Policy) error {
	checks := p.Checks + 1
	if checks >= pol.MaxChecks {
		return save(ctx, tx, p, update{state: ReviewRequired, checks: &checks})
	}
	return save(ctx, tx, p, update{state: p.State, checks: &checks, nextCheckIn: &pol.CheckDelay})
}
