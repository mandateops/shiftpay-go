package worker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"net/http"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/mandateops/shiftpay-go/internal/paystack"
)

// maxWebhookBody bounds a notification body before it is read.
const maxWebhookBody = 64 << 10

// WebhookHandler authenticates Paystack notifications and stores them durably before answering.
// Processing happens later in ProcessInboxOnce, so a slow ledger never delays Paystack's retry clock.
func WebhookHandler(db *pgxpool.Pool, secret string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxWebhookBody))
		if err != nil {
			http.Error(w, "body too large", http.StatusRequestEntityTooLarge)
			return
		}
		ev, err := paystack.ParseWebhook(secret, raw, r.Header.Get("x-paystack-signature"))
		if errors.Is(err, paystack.ErrBadSignature) {
			http.Error(w, "invalid signature", http.StatusUnauthorized)
			return
		}
		if err != nil {
			http.Error(w, "malformed", http.StatusBadRequest)
			return
		}
		if err := storeEvent(r.Context(), db, ev, raw); err != nil {
			http.Error(w, "try again", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
}

// storeEvent writes a notification once. Paystack events carry no event ID, so the key is the event
// type, the transfer and a digest of the exact body: a redelivery of the same body is a no-op.
func storeEvent(ctx context.Context, db *pgxpool.Pool, ev paystack.Event, raw []byte) error {
	sum := sha256.Sum256(raw)
	key := ev.Type + ":" + ev.Reference + ":" + hex.EncodeToString(sum[:])
	_, err := db.Exec(ctx, `INSERT INTO webhook_inbox (provider, dedupe_key, event_type, reference, payload)
		VALUES ('paystack', $1, $2, $3, $4) ON CONFLICT (dedupe_key) DO NOTHING`, key, ev.Type, ev.Reference, raw)
	return err
}

// Metrics exposes queue and reconciliation health, read from the database at scrape time so every
// replica reports the same numbers. Labels carry states only, never tenant or payout data.
func Metrics(db *pgxpool.Pool) http.Handler {
	reg := prometheus.NewRegistry()
	reg.MustRegister(collector{db: db})
	return promhttp.HandlerFor(reg, promhttp.HandlerOpts{})
}

type collector struct{ db *pgxpool.Pool }

var (
	payoutsDesc    = prometheus.NewDesc("shiftpay_payouts", "Payouts by state.", []string{"state"}, nil)
	queueAgeDesc   = prometheus.NewDesc("shiftpay_submit_queue_oldest_seconds", "Age of the oldest ready submission job.", nil, nil)
	unknownAgeDesc = prometheus.NewDesc("shiftpay_outcome_unknown_oldest_seconds", "Age of the oldest payout with an unknown outcome.", nil, nil)
	inboxLagDesc   = prometheus.NewDesc("shiftpay_webhook_inbox_pending", "Verified notifications not yet processed.", nil, nil)
	imbalanceDesc  = prometheus.NewDesc("shiftpay_ledger_unbalanced_transactions", "Ledger transactions whose debits and credits differ.", nil, nil)
)

func (collector) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{payoutsDesc, queueAgeDesc, unknownAgeDesc, inboxLagDesc, imbalanceDesc} {
		ch <- d
	}
}

func (c collector) Collect(ch chan<- prometheus.Metric) {
	ctx := context.Background()
	if rows, err := c.db.Query(ctx, `SELECT state, count(*) FROM payouts GROUP BY state`); err == nil {
		for rows.Next() {
			var state string
			var n float64
			if rows.Scan(&state, &n) == nil {
				ch <- prometheus.MustNewConstMetric(payoutsDesc, prometheus.GaugeValue, n, state)
			}
		}
		rows.Close()
	}
	gauge := func(d *prometheus.Desc, q string) {
		var v float64
		if c.db.QueryRow(ctx, q).Scan(&v) == nil {
			ch <- prometheus.MustNewConstMetric(d, prometheus.GaugeValue, v)
		}
	}
	gauge(queueAgeDesc, `SELECT coalesce(extract(epoch FROM now() - min(available_at)), 0) FROM outbox WHERE delivered_at IS NULL AND available_at <= now()`)
	gauge(unknownAgeDesc, `SELECT coalesce(extract(epoch FROM now() - min(updated_at)), 0) FROM payouts WHERE state = 'outcome_unknown'`)
	gauge(inboxLagDesc, `SELECT count(*) FROM webhook_inbox WHERE processed_at IS NULL`)
	gauge(imbalanceDesc, `SELECT count(*) FROM (SELECT transaction_id FROM ledger_entries GROUP BY transaction_id
		HAVING sum(CASE direction WHEN 'debit' THEN amount_minor ELSE -amount_minor END) <> 0) x`)
}
