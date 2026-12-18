// Package ledger owns ShiftPay's double-entry postings. It is the only writer of ledger tables.
//
// Accounts (tenant perspective, debit-normal):
//   - available: funds the tenant placed with ShiftPay and has not committed.
//   - external_clearing: contra account for deposits arriving from outside.
//   - payout_reserve (scope "payout:<id>"): the amount held for one payout.
//   - paid_out (scope "payout:<id>"): the amount that left through the provider for one payout.
//
// Each movement below posts one balanced transaction under a unique post key, so a retried posting
// is a no-op and can never double-count.
package ledger

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	"github.com/mandateops/shiftpay-go/internal/domain"
)

// Currency is the only currency ShiftPay settles.
const Currency = "ZAR"

// AvailableAccountName names the account payouts are funded from, as reported in payout history.
const AvailableAccountName = string(available)

// ErrInsufficientFunds means the available balance is below the requested reservation.
var ErrInsufficientFunds = errors.New("insufficient available funds")

type kind string

const (
	available        kind = "available"
	externalClearing kind = "external_clearing"
	payoutReserve    kind = "payout_reserve"
	paidOut          kind = "paid_out"
)

const tenantScope = "tenant"

func payoutScope(payoutID string) string { return "payout:" + payoutID }

func account(ctx context.Context, tx pgx.Tx, tenant string, k kind, scope string) (string, error) {
	var id string
	err := tx.QueryRow(ctx, `INSERT INTO ledger_accounts (id, tenant_id, currency, kind, scope) VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT (tenant_id, currency, kind, scope) DO UPDATE SET kind = EXCLUDED.kind RETURNING id`,
		domain.NewID("acct"), tenant, Currency, string(k), scope).Scan(&id)
	return id, err
}

type leg struct {
	from, to           kind
	fromScope, toScope string
}

// move posts amount from one account to another (debit "to", credit "from").
// It returns false when the post key was already used.
func move(ctx context.Context, tx pgx.Tx, m movement) (bool, error) {
	debit, err := account(ctx, tx, m.tenant, m.leg.to, m.leg.toScope)
	if err != nil {
		return false, err
	}
	credit, err := account(ctx, tx, m.tenant, m.leg.from, m.leg.fromScope)
	if err != nil {
		return false, err
	}
	txID := domain.NewID("ltx")
	tag, err := tx.Exec(ctx, `INSERT INTO ledger_transactions (id, tenant_id, event_type, business_ref, post_key)
		VALUES ($1, $2, $3, $4, $5) ON CONFLICT (tenant_id, post_key) DO NOTHING`,
		txID, m.tenant, m.eventType, m.businessRef, m.eventType+":"+m.businessRef)
	if err != nil || tag.RowsAffected() == 0 {
		return false, err
	}
	_, err = tx.Exec(ctx, `INSERT INTO ledger_entries (transaction_id, account_id, direction, amount_minor)
		VALUES ($1, $2, 'debit', $4), ($1, $3, 'credit', $4)`, txID, debit, credit, m.amount)
	return err == nil, err
}

type movement struct {
	tenant      string
	eventType   string
	businessRef string
	amount      int64
	leg         leg
}

// Deposit records funds arriving for a tenant. A repeated reference returns false.
func Deposit(ctx context.Context, tx pgx.Tx, tenant, reference string, amount int64) (bool, error) {
	return move(ctx, tx, movement{tenant, "deposit", reference, amount,
		leg{from: externalClearing, fromScope: tenantScope, to: available, toScope: tenantScope}})
}

// LockAvailable locks the tenant's available account for the rest of the transaction, serialising
// every reservation against it, and returns its balance.
func LockAvailable(ctx context.Context, tx pgx.Tx, tenant string) (int64, error) {
	id, err := account(ctx, tx, tenant, available, tenantScope)
	if err != nil {
		return 0, err
	}
	if _, err := tx.Exec(ctx, `SELECT 1 FROM ledger_accounts WHERE id = $1 FOR UPDATE`, id); err != nil {
		return 0, err
	}
	return balance(ctx, tx, id)
}

func balance(ctx context.Context, tx pgx.Tx, accountID string) (int64, error) {
	var bal int64
	err := tx.QueryRow(ctx, `SELECT coalesce(sum(CASE direction WHEN 'debit' THEN amount_minor ELSE -amount_minor END), 0)
		FROM ledger_entries WHERE account_id = $1`, accountID).Scan(&bal)
	return bal, err
}

// Reserve holds a payout's amount in its own reserve account. Call LockAvailable first.
func Reserve(ctx context.Context, tx pgx.Tx, tenant, payoutID string, amount int64) error {
	_, err := move(ctx, tx, movement{tenant, "reserve", payoutID, amount,
		leg{from: available, fromScope: tenantScope, to: payoutReserve, toScope: payoutScope(payoutID)}})
	return err
}

// Consume spends the held amount on the provider's effect.
func Consume(ctx context.Context, tx pgx.Tx, tenant, payoutID string, amount int64) error {
	_, err := move(ctx, tx, movement{tenant, "consume", payoutID, amount,
		leg{from: payoutReserve, fromScope: payoutScope(payoutID), to: paidOut, toScope: payoutScope(payoutID)}})
	return err
}

// Release returns the held amount to available. Only for payouts proven not to have executed.
func Release(ctx context.Context, tx pgx.Tx, tenant, payoutID string, amount int64) error {
	_, err := move(ctx, tx, movement{tenant, "release", payoutID, amount,
		leg{from: payoutReserve, fromScope: payoutScope(payoutID), to: available, toScope: tenantScope}})
	return err
}

// Rehold moves a released amount back into the payout's reserve when Paystack later reports the
// transfer succeeded. Available may go negative: that is the true position until a person resolves it.
func Rehold(ctx context.Context, tx pgx.Tx, tenant, payoutID string, amount int64) error {
	_, err := move(ctx, tx, movement{tenant, "rehold", payoutID, amount,
		leg{from: available, fromScope: tenantScope, to: payoutReserve, toScope: payoutScope(payoutID)}})
	return err
}

// Reverse is the compensating entry when a paid transfer comes back. The consume entry stays.
func Reverse(ctx context.Context, tx pgx.Tx, tenant, payoutID string, amount int64) error {
	_, err := move(ctx, tx, movement{tenant, "reverse", payoutID, amount,
		leg{from: paidOut, fromScope: payoutScope(payoutID), to: available, toScope: tenantScope}})
	return err
}

// PayoutStocks is one payout's committed and consumed amounts. Consumed is gross: every amount ever
// spent on the payout's transfer. A later reversal returns money through a separate entry and does
// not undo the fact that the transfer happened.
type PayoutStocks struct {
	Committed int64
	Consumed  int64
}

// ReadPayoutStocks reads the reserve and paid-out balances of one payout in a single statement.
func ReadPayoutStocks(ctx context.Context, q pgx.Tx, tenant, payoutID string) (PayoutStocks, error) {
	var s PayoutStocks
	err := q.QueryRow(ctx, `SELECT
		  coalesce(sum(CASE WHEN a.kind = 'payout_reserve' THEN (CASE le.direction WHEN 'debit' THEN le.amount_minor ELSE -le.amount_minor END) END), 0),
		  coalesce(sum(CASE WHEN a.kind = 'paid_out' AND le.direction = 'debit' THEN le.amount_minor END), 0)
		FROM ledger_accounts a JOIN ledger_entries le ON le.account_id = a.id
		WHERE a.tenant_id = $1 AND a.scope = $2`, tenant, payoutScope(payoutID)).Scan(&s.Committed, &s.Consumed)
	return s, err
}
