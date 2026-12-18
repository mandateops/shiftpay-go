// Package worker runs ShiftPay's provider-facing loops: submission, reconciliation and webhook
// processing. It is the only component that holds the Paystack secret key.
package worker

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"golang.org/x/time/rate"

	"github.com/mandateops/shiftpay-go/internal/payout"
	"github.com/mandateops/shiftpay-go/internal/paystack"
)

// Provider is the part of Paystack the worker uses.
type Provider interface {
	Initiate(ctx context.Context, t paystack.Transfer) paystack.Result
	InitiateBulk(ctx context.Context, ts []paystack.Transfer) ([]paystack.Result, error)
	Verify(ctx context.Context, t paystack.Transfer) (paystack.Result, error)
}

// Config tunes the worker.
type Config struct {
	Policy payout.Policy
	// Lease is how long a claimed submission belongs to one worker. A worker that dies mid-request
	// leaves the payout in submitting; after the lease, another worker records it as recovered.
	Lease time.Duration
	// BatchSize is how many submissions one pass claims. Above 1 the worker uses bulk transfers.
	BatchSize int
	// BulkInterval is the minimum gap between bulk requests (Paystack documents five seconds).
	BulkInterval time.Duration
	// Poll is the idle wait between passes.
	Poll time.Duration
}

// Worker owns the loops. Every method is safe to run in several processes at once.
type Worker struct {
	db       *pgxpool.Pool
	provider Provider
	cfg      Config
	log      *slog.Logger
	bulk     *rate.Limiter
	// lastBulk is when the previous bulk request was sent. Paystack's spacing
	// applies between sends, so it is enforced again just before each one.
	lastBulk time.Time
}

// New builds a Worker.
func New(db *pgxpool.Pool, provider Provider, cfg Config, log *slog.Logger) *Worker {
	if cfg.BatchSize < 1 {
		cfg.BatchSize = 1
	}
	if cfg.BatchSize > paystack.MaxBulk {
		cfg.BatchSize = paystack.MaxBulk
	}
	return &Worker{db: db, provider: provider, cfg: cfg, log: log, bulk: rate.NewLimiter(rate.Every(cfg.BulkInterval), 1)}
}

// Run loops until ctx ends. Each pass that found work runs again at once.
func (w *Worker) Run(ctx context.Context) error {
	for {
		busy := false
		for _, pass := range []func(context.Context) (int, error){w.SubmitOnce, w.ReconcileOnce, w.ProcessInboxOnce} {
			n, err := pass(ctx)
			if err != nil && !errors.Is(err, context.Canceled) {
				w.log.Error("worker pass failed", "err", err)
				continue
			}
			busy = busy || n > 0
		}
		if busy {
			continue
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(w.cfg.Poll):
		}
	}
}

func (w *Worker) inTx(ctx context.Context, fn func(pgx.Tx) error) error {
	return pgx.BeginFunc(ctx, w.db, fn)
}

// claim leases up to BatchSize ready submission jobs.
func (w *Worker) claim(ctx context.Context) ([]string, error) {
	var ids []string
	err := w.inTx(ctx, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `UPDATE outbox SET lease_until = now() + make_interval(secs => $2), deliveries = deliveries + 1
			WHERE payout_id IN (SELECT payout_id FROM outbox
			  WHERE delivered_at IS NULL AND available_at <= now() AND (lease_until IS NULL OR lease_until < now())
			  ORDER BY available_at LIMIT $1 FOR UPDATE SKIP LOCKED)
			RETURNING payout_id`, w.cfg.BatchSize, w.cfg.Lease.Seconds())
		if err != nil {
			return err
		}
		ids, err = pgx.CollectRows(rows, pgx.RowTo[string])
		return err
	})
	return ids, err
}

// SubmitOnce claims ready payouts, records each attempt, sends them and settles each reply.
func (w *Worker) SubmitOnce(ctx context.Context) (int, error) {
	if w.cfg.BatchSize > 1 {
		// Pace before claiming, so no lease is spent waiting for the next bulk slot.
		if err := w.bulk.Wait(ctx); err != nil {
			return 0, err
		}
	}
	ids, err := w.claim(ctx)
	if err != nil || len(ids) == 0 {
		return 0, err
	}
	var started []payout.Payout
	for _, id := range ids {
		p, ok, err := w.begin(ctx, id)
		if err != nil {
			return len(ids), err
		}
		if ok {
			started = append(started, p)
		}
	}
	if len(started) == 0 {
		return len(ids), nil
	}
	// Renew the leases now, so each one covers the whole request however long the begin
	// transactions took. The worker refuses to start unless the request timeout fits in a lease.
	if err := w.renew(ctx, started); err != nil {
		return len(ids), err
	}
	if w.cfg.BatchSize > 1 {
		// The wait before claiming spaces the claims; claiming and beginning take varying
		// time, so the sends themselves are spaced here. The wait is shorter than one
		// interval, which the worker refuses to start unless it is shorter than a lease, and
		// the leases are renewed again after it.
		if err := w.spaceBulk(ctx); err != nil {
			return len(ids), err
		}
		if err := w.renew(ctx, started); err != nil {
			return len(ids), err
		}
		w.lastBulk = time.Now()
	}
	results, err := w.send(ctx, started)
	if err != nil {
		return len(ids), err
	}
	for i, p := range started {
		if err := w.finish(ctx, p.ID, results[i]); err != nil {
			return len(ids), err
		}
	}
	return len(ids), nil
}

// begin records the attempt before sending. A job whose payout is no longer queued is spent; one
// still in submitting belonged to a worker that died, so its outcome is unknown.
func (w *Worker) begin(ctx context.Context, id string) (payout.Payout, bool, error) {
	var p payout.Payout
	started := false
	err := w.inTx(ctx, func(tx pgx.Tx) error {
		var err error
		if p, err = payout.Lock(ctx, tx, id); err != nil {
			return err
		}
		switch p.State {
		case payout.Queued:
			attempt, err := payout.BeginAttempt(ctx, tx, p)
			if err != nil {
				return err
			}
			p.State, p.Attempts, started = payout.Submitting, attempt, true
			return nil
		case payout.Submitting:
			if err := payout.Recovered(ctx, tx, p, w.cfg.Policy); err != nil {
				return err
			}
		}
		return deliver(ctx, tx, id)
	})
	return p, started, err
}

// spaceBulk waits until one bulk interval has passed since the previous bulk send.
func (w *Worker) spaceBulk(ctx context.Context) error {
	wait := time.Until(w.lastBulk.Add(w.cfg.BulkInterval))
	if wait <= 0 {
		return nil
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(wait):
		return nil
	}
}

func (w *Worker) renew(ctx context.Context, ps []payout.Payout) error {
	ids := make([]string, len(ps))
	for i, p := range ps {
		ids[i] = p.ID
	}
	_, err := w.db.Exec(ctx, `UPDATE outbox SET lease_until = now() + make_interval(secs => $2) WHERE payout_id = ANY($1)`,
		ids, w.cfg.Lease.Seconds())
	return err
}

func (w *Worker) send(ctx context.Context, ps []payout.Payout) ([]paystack.Result, error) {
	if w.cfg.BatchSize == 1 {
		return []paystack.Result{w.provider.Initiate(ctx, ps[0].Transfer())}, nil
	}
	ts := make([]paystack.Transfer, len(ps))
	for i, p := range ps {
		ts[i] = p.Transfer()
	}
	return w.provider.InitiateBulk(ctx, ts)
}

func (w *Worker) finish(ctx context.Context, id string, r paystack.Result) error {
	return w.inTx(ctx, func(tx pgx.Tx) error {
		p, err := payout.Lock(ctx, tx, id)
		if err != nil {
			return err
		}
		requeue, err := payout.FinishAttempt(ctx, tx, p, r, w.cfg.Policy)
		if err != nil {
			return err
		}
		if requeue {
			return rearm(ctx, tx, id, w.cfg.Policy.RetryDelay)
		}
		return deliver(ctx, tx, id)
	})
}

func deliver(ctx context.Context, tx pgx.Tx, id string) error {
	_, err := tx.Exec(ctx, `UPDATE outbox SET delivered_at = now(), lease_until = NULL WHERE payout_id = $1`, id)
	return err
}

func rearm(ctx context.Context, tx pgx.Tx, id string, delay time.Duration) error {
	_, err := tx.Exec(ctx, `UPDATE outbox SET delivered_at = NULL, lease_until = NULL, available_at = now() + make_interval(secs => $2)
		WHERE payout_id = $1`, id, delay.Seconds())
	return err
}

// reconcileBatch bounds how many payouts one reconciliation pass reads.
const reconcileBatch = 50

// ReconcileOnce reads the provider for unresolved payouts that are due a check.
func (w *Worker) ReconcileOnce(ctx context.Context) (int, error) {
	var due []payout.Payout
	err := w.inTx(ctx, func(tx pgx.Tx) error {
		// Claim by pushing next_check_at forward so concurrent reconcilers skip these rows.
		rows, err := tx.Query(ctx, `UPDATE payouts SET next_check_at = now() + make_interval(secs => $2)
			WHERE id IN (SELECT id FROM payouts WHERE state IN ('outcome_unknown', 'provider_pending') AND next_check_at <= now()
			  ORDER BY next_check_at LIMIT $1 FOR UPDATE SKIP LOCKED)
			RETURNING id, provider_reference, recipient_code, amount_minor`, reconcileBatch, w.cfg.Lease.Seconds())
		if err != nil {
			return err
		}
		due, err = pgx.CollectRows(rows, func(r pgx.CollectableRow) (payout.Payout, error) {
			var p payout.Payout
			return p, r.Scan(&p.ID, &p.Reference, &p.Recipient, &p.AmountMinor)
		})
		return err
	})
	if err != nil {
		return 0, err
	}
	for _, d := range due {
		r, verr := w.provider.Verify(ctx, d.Transfer())
		if err := w.applyCheck(ctx, d.ID, r, verr); err != nil {
			return len(due), err
		}
	}
	return len(due), nil
}

func (w *Worker) applyCheck(ctx context.Context, id string, r paystack.Result, verr error) error {
	return w.inTx(ctx, func(tx pgx.Tx) error {
		p, err := payout.Lock(ctx, tx, id)
		if err != nil {
			return err
		}
		switch {
		case errors.Is(verr, paystack.ErrNotFound):
			requeue, err := payout.NotFound(ctx, tx, p, w.cfg.Policy)
			if err != nil || !requeue {
				return err
			}
			return rearm(ctx, tx, id, 0)
		case verr != nil || r.Disposition != paystack.Accepted:
			return payout.CheckFailed(ctx, tx, p, w.cfg.Policy)
		default:
			return payout.Observed(ctx, tx, p, "verify", r, w.cfg.Policy)
		}
	})
}

// inboxBatch bounds how many notifications one pass processes.
const inboxBatch = 100

// ProcessInboxOnce applies verified notifications. The payout is found by our own reference, so a
// notification can only ever affect the payout that carries it.
func (w *Worker) ProcessInboxOnce(ctx context.Context) (int, error) {
	n := 0
	for ; n < inboxBatch; n++ {
		done, err := w.processOne(ctx)
		if err != nil || !done {
			return n, err
		}
	}
	return n, nil
}

// maxInboxFailures is how often one notification may fail before it is parked for a person, so a
// single bad row cannot block the rows behind it.
const maxInboxFailures = 5

func (w *Worker) processOne(ctx context.Context) (bool, error) {
	found := false
	var id int64
	err := w.inTx(ctx, func(tx pgx.Tx) error {
		var ev paystack.Event
		err := tx.QueryRow(ctx, `SELECT id, event_type, reference, coalesce(payload->'data'->>'transfer_code', ''), coalesce(payload->'data'->>'status', '')
			FROM webhook_inbox WHERE processed_at IS NULL ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED`).
			Scan(&id, &ev.Type, &ev.Reference, &ev.TransferCode, &ev.Status)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		found = true
		outcome, err := w.applyEvent(ctx, tx, ev)
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `UPDATE webhook_inbox SET processed_at = now(), outcome = $2 WHERE id = $1`, id, outcome)
		return err
	})
	if err != nil && found {
		if _, perr := w.db.Exec(ctx, `UPDATE webhook_inbox SET failures = failures + 1,
			processed_at = CASE WHEN failures + 1 >= $2 THEN now() END,
			outcome = CASE WHEN failures + 1 >= $2 THEN 'parked_after_errors' END WHERE id = $1`, id, maxInboxFailures); perr != nil {
			return found, errors.Join(err, perr)
		}
	}
	return found, err
}

// eventStatus maps a notification type to the transfer status it announces.
var eventStatus = map[string]string{"transfer.success": "success", "transfer.failed": "failed", "transfer.reversed": "reversed"}

func (w *Worker) applyEvent(ctx context.Context, tx pgx.Tx, ev paystack.Event) (string, error) {
	status, ok := eventStatus[ev.Type]
	if !ok {
		return "ignored_type", nil
	}
	p, err := payout.LockByReference(ctx, tx, ev.Reference)
	if errors.Is(err, pgx.ErrNoRows) {
		return "unknown_reference", nil
	}
	if err != nil {
		return "", err
	}
	if p.TransferCode != nil && ev.TransferCode != "" && *p.TransferCode != ev.TransferCode {
		// The notification names a different transfer than the one we recorded: do not trust it.
		return "transfer_code_mismatch", payout.CheckFailed(ctx, tx, p, w.cfg.Policy)
	}
	r := paystack.Result{Reference: ev.Reference, Disposition: paystack.Accepted, Status: status, TransferCode: ev.TransferCode}
	outcome := "applied"
	if p.State == payout.Submitting {
		// Recorded as an observation only; the attempt's own reply, or reconciliation after a lost
		// reply, settles the payout.
		outcome = "observed_in_flight"
	}
	return outcome, payout.Observed(ctx, tx, p, "webhook", r, w.cfg.Policy)
}
