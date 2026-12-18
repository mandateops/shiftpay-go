package tests

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/mandateops/shiftpay-go/internal/api"
	"github.com/mandateops/shiftpay-go/internal/auth"
	"github.com/mandateops/shiftpay-go/internal/paystack"
	"github.com/mandateops/shiftpay-go/internal/paystack/paystacktest"
	"github.com/mandateops/shiftpay-go/internal/worker"
)

// scripted answers each call from a queue, so a test can stage Paystack's eventual consistency.
type scripted struct {
	mu       sync.Mutex
	initiate []paystack.Result
	verify   []func(paystack.Transfer) (paystack.Result, error)
}

func (s *scripted) Initiate(_ context.Context, t paystack.Transfer) paystack.Result {
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.initiate[0]
	s.initiate = s.initiate[1:]
	r.Reference = t.Reference
	return r
}

func (s *scripted) InitiateBulk(context.Context, []paystack.Transfer) ([]paystack.Result, error) {
	panic("not used")
}

func (s *scripted) Verify(_ context.Context, t paystack.Transfer) (paystack.Result, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	next := s.verify[0]
	if len(s.verify) > 1 {
		s.verify = s.verify[1:]
	}
	return next(t)
}

func notFound(paystack.Transfer) (paystack.Result, error) {
	return paystack.Result{}, paystack.ErrNotFound
}

// Review F1: attempt 1 times out, Paystack cannot see it yet, the resend is refused. The refusal
// says nothing about attempt 1, so the amount must stay held for a person, not be released.
func TestRefusalAfterUnknownHolds(t *testing.T) {
	e := setup(t)
	e.dispatchedRun("batch-f1", 1, 2500)
	p := &scripted{
		initiate: []paystack.Result{
			{Disposition: paystack.Unknown, EndedBy: paystack.EndedByTimeout},
			{Disposition: paystack.Refused, EndedBy: paystack.EndedByResponse},
		},
		verify: []func(paystack.Transfer) (paystack.Result, error){notFound},
	}
	drain(t, e.workerWith(p, worker.Config{}))
	if s := e.payoutStates(); s["review_required"] != 1 {
		t.Fatalf("states %v", s)
	}
	if bal := e.availableBalance(); bal != 0 {
		t.Fatalf("released while attempt 1 may exist: available %d", bal)
	}
}

// Review F1: a single not-found read does not justify a resend.
func TestOneNotFoundDoesNotResend(t *testing.T) {
	e := setup(t)
	e.dispatchedRun("batch-nf1", 1, 2500)
	p := &scripted{
		initiate: []paystack.Result{{Disposition: paystack.Unknown, EndedBy: paystack.EndedByTimeout}},
		verify:   []func(paystack.Transfer) (paystack.Result, error){notFound},
	}
	w := e.workerWith(p, worker.Config{})
	ctx := context.Background()
	if _, err := w.SubmitOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := w.ReconcileOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if s := e.payoutStates(); s["outcome_unknown"] != 1 {
		t.Fatalf("resent after one not-found read: %v", s)
	}
}

// Review F3: a payout released on refusal that Paystack later reports paid is held again, and a
// payout under review absorbs every later report.
func TestContradictionReholdsAndReviewAbsorbs(t *testing.T) {
	e := setup(t)
	e.dispatchedRun("batch-f3", 1, 1000)
	w := e.worker(worker.Config{})
	e.fake.Arm(paystacktest.Refuse)
	drain(t, w)
	if bal := e.availableBalance(); bal != 1000 {
		t.Fatalf("after refusal available %d", bal)
	}
	var ref string
	_ = e.db.QueryRow(context.Background(), `SELECT provider_reference FROM payouts`).Scan(&ref)
	h := worker.WebhookHandler(e.db, paystacktest.Secret)
	postWebhook(t, h, "transfer.success", ref, "TRF_x", "")
	drain(t, w)
	if s := e.payoutStates(); s["review_required"] != 1 {
		t.Fatalf("states %v", s)
	}
	if bal := e.availableBalance(); bal != 0 {
		t.Fatalf("available still counts paid money: %d", bal)
	}
	postWebhook(t, h, "transfer.reversed", ref, "TRF_x", "")
	drain(t, w)
	if n := e.count(`SELECT count(*) FROM ledger_transactions WHERE event_type IN ('release', 'reverse', 'consume')`); n != 1 {
		t.Fatalf("review_required payout moved money: %d postings", n)
	}
	e.assertLedgerBalanced()
}

// Review F7: an acknowledged transfer that Paystack later cannot find counts toward the check limit.
func TestPendingNotFoundReachesReview(t *testing.T) {
	e := setup(t)
	e.dispatchedRun("batch-f7", 1, 1000)
	p := &scripted{
		initiate: []paystack.Result{{Disposition: paystack.Accepted, EndedBy: paystack.EndedByResponse, Status: "pending", TransferCode: "TRF_1"}},
		verify:   []func(paystack.Transfer) (paystack.Result, error){notFound},
	}
	drain(t, e.workerWith(p, worker.Config{}))
	if s := e.payoutStates(); s["review_required"] != 1 {
		t.Fatalf("states %v", s)
	}
}

// Review F6: a notification arriving while the attempt is in flight is recorded, not claimed applied.
func TestWebhookDuringAttemptIsObservedOnly(t *testing.T) {
	e := setup(t)
	e.dispatchedRun("batch-f6", 1, 1000)
	e.worker(worker.Config{})
	client, _ := paystack.New(paystack.Config{BaseURL: e.fake.URL, SecretKey: paystacktest.Secret})
	dying := e.workerWith(crashing{client}, worker.Config{Lease: time.Hour})
	func() {
		defer func() { _ = recover() }()
		_, _ = dying.SubmitOnce(context.Background())
	}()
	var ref string
	_ = e.db.QueryRow(context.Background(), `SELECT provider_reference FROM payouts`).Scan(&ref)
	postWebhook(t, worker.WebhookHandler(e.db, paystacktest.Secret), "transfer.success", ref, "", "")
	if _, err := e.worker(worker.Config{}).ProcessInboxOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	var outcome string
	_ = e.db.QueryRow(context.Background(), `SELECT outcome FROM webhook_inbox`).Scan(&outcome)
	if outcome != "observed_in_flight" {
		t.Fatalf("outcome %q", outcome)
	}
	if n := e.count(`SELECT count(*) FROM provider_observations WHERE origin = 'webhook'`); n != 1 {
		t.Fatalf("observation not recorded: %d", n)
	}
}

// Review F8: a notification that keeps failing is parked, and the ones behind it are processed.
func TestPoisonNotificationIsParked(t *testing.T) {
	e := setup(t)
	e.dispatchedRun("batch-f8", 2, 1000)
	w := e.worker(worker.Config{})
	e.fake.NewTransferStatus("pending")
	ctx := context.Background()
	_, _ = w.SubmitOnce(ctx)
	_, _ = w.SubmitOnce(ctx)
	var bad, good string
	_ = e.db.QueryRow(ctx, `SELECT provider_reference FROM payouts ORDER BY id LIMIT 1`).Scan(&bad)
	_ = e.db.QueryRow(ctx, `SELECT provider_reference FROM payouts ORDER BY id DESC LIMIT 1`).Scan(&good)
	// Make every observation of the first payout fail, as a persistent fault would.
	if _, err := e.db.Exec(ctx, `CREATE FUNCTION boom() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN IF NEW.payout_id = (SELECT id FROM payouts WHERE provider_reference = '`+bad+`') THEN RAISE EXCEPTION 'boom'; END IF; RETURN NEW; END $$;
		CREATE TRIGGER boom BEFORE INSERT ON provider_observations FOR EACH ROW EXECUTE FUNCTION boom();`); err != nil {
		t.Fatal(err)
	}
	h := worker.WebhookHandler(e.db, paystacktest.Secret)
	postWebhook(t, h, "transfer.success", bad, "", "")
	postWebhook(t, h, "transfer.success", good, "", "")
	for i := 0; i < 10; i++ {
		_, _ = w.ProcessInboxOnce(ctx)
	}
	var parked string
	_ = e.db.QueryRow(ctx, `SELECT outcome FROM webhook_inbox WHERE reference = $1`, bad).Scan(&parked)
	if parked != "parked_after_errors" {
		t.Fatalf("bad row outcome %q", parked)
	}
	var state string
	_ = e.db.QueryRow(ctx, `SELECT state FROM payouts WHERE provider_reference = $1`, good).Scan(&state)
	if state != "succeeded" {
		t.Fatalf("row behind the poison one not processed: %s", state)
	}
}

// Review F9: another principal reusing an Idempotency-Key gets 409, not the first caller's reply.
func TestIdempotencyKeyBoundToCaller(t *testing.T) {
	e := setupWith(t, api.Config{TwoPersonThresholdMinor: 100, ManualDeposits: true})
	p := e.recipients(1)
	mk := e.token("maker-1", maker...)
	id := e.must(201, e.do(mk, "POST", "/v1/pay-runs", "c-f9", payRunBody("batch-f9", p, flat(5000))))["payRunId"].(string)
	e.must(200, e.do(mk, "POST", "/v1/pay-runs/"+id+"/validate", "v-f9", nil))
	hash := e.must(200, e.do(mk, "POST", "/v1/pay-runs/"+id+"/submit", "s-f9", nil))["manifestHash"]
	body := map[string]any{"manifestHash": hash, "approvalReason": "x"}
	e.must(202, e.do(e.token("approver-1", approver...), "POST", "/v1/pay-runs/"+id+"/approve", "shared-key", body))
	e.must(409, e.do(e.token("approver-2", approver...), "POST", "/v1/pay-runs/"+id+"/approve", "shared-key", body))
}

// Review F4: manual deposits are off unless configured.
func TestManualDepositsDisabledByDefault(t *testing.T) {
	e := setupWith(t, api.Config{})
	e.must(404, e.do(e.token("admin-1", admin...), "POST", "/v1/funding/deposits", "dep-off",
		map[string]any{"currency": "ZAR", "amountMinor": "100", "reference": "r1"}))
}

// Review F10: a JWT cannot claim a service-account subject.
func TestJWTCannotPoseAsServiceAccount(t *testing.T) {
	e := setup(t)
	tok, _ := auth.Sign(secret, auth.Principal{Subject: auth.ServicePrefix + "operator", Tenant: e.tenant, Roles: approver}, time.Hour)
	e.must(401, e.do(tok, "GET", "/v1/pay-runs/x", "", nil))
}
