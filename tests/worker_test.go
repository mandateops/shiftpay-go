package tests

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/mandateops/shiftpay-go/internal/auth"
	"github.com/mandateops/shiftpay-go/internal/paystack"
	"github.com/mandateops/shiftpay-go/internal/paystack/paystacktest"
	"github.com/mandateops/shiftpay-go/internal/worker"
)

func (e *env) assertEvents(payoutID string, want ...string) {
	e.t.Helper()
	if got := e.eventKinds(payoutID); !reflect.DeepEqual(got, want) {
		e.t.Fatalf("events\n got %v\nwant %v", got, want)
	}
}

// A01 baseline: one payout, one transfer, consumed exactly once.
func TestA01Baseline(t *testing.T) {
	e := setup(t)
	e.dispatchedRun("batch-a01", 1, 2500)
	drain(t, e.worker(worker.Config{}))
	id := e.onlyPayout()
	e.assertEvents(id, "reserved", "submitted", "outcome:confirmed:response", "consumed")
	if tr := e.fake.Transfers(); len(tr) != 1 {
		t.Fatalf("transfers %d", len(tr))
	}
	if s := e.payoutStates(); s["succeeded"] != 1 {
		t.Fatalf("states %v", s)
	}
	e.assertLedgerBalanced()
}

// SP-05/A02: Paystack accepts, the reply is lost. The amount stays held, the outcome is unknown until
// Paystack is read, and reconciliation finds the one transfer without sending again.
func TestSP05LostResponse(t *testing.T) {
	e := setup(t)
	e.dispatchedRun("batch-sp05", 1, 2500)
	w := e.worker(worker.Config{})
	e.fake.Arm(paystacktest.LoseResponse)
	if _, err := w.SubmitOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	id := e.onlyPayout()
	if s := e.payoutStates(); s["outcome_unknown"] != 1 {
		t.Fatalf("states after lost reply %v", s)
	}
	if bal := e.availableBalance(); bal != 0 {
		t.Fatalf("amount released on an unknown outcome: available %d", bal)
	}
	drain(t, w)
	e.assertEvents(id, "reserved", "submitted", "outcome:unknown:connection_lost", "late_outcome", "consumed")
	if tr := e.fake.Transfers(); len(tr) != 1 {
		t.Fatalf("transfers %d", len(tr))
	}
	e.assertLedgerBalanced()
}

// A server error before Paystack created anything: reconciliation finds no transfer and resends
// under the same reference; still exactly one transfer.
func TestUnknownThenNotFoundResends(t *testing.T) {
	e := setup(t)
	e.dispatchedRun("batch-nf", 1, 2500)
	w := e.worker(worker.Config{})
	e.fake.Arm(paystacktest.ServerError)
	drain(t, w)
	id := e.onlyPayout()
	e.assertEvents(id, "reserved", "submitted", "outcome:unknown:error_status", "submitted", "outcome:confirmed:response", "consumed")
	var refs []string
	for ref := range e.fake.Transfers() {
		refs = append(refs, ref)
	}
	var sent []string
	rows, _ := e.db.Query(context.Background(), `SELECT DISTINCT provider_key FROM payout_events WHERE kind = 'submitted'`)
	for rows.Next() {
		var k string
		_ = rows.Scan(&k)
		sent = append(sent, k)
	}
	rows.Close()
	if len(refs) != 1 || len(sent) != 1 || refs[0] != sent[0] {
		t.Fatalf("one stable reference expected: provider %v sent %v", refs, sent)
	}
}

// A03: a definite refusal executes nothing and releases the held amount.
func TestA03Refusal(t *testing.T) {
	e := setup(t)
	e.dispatchedRun("batch-a03", 1, 2500)
	w := e.worker(worker.Config{})
	e.fake.Arm(paystacktest.Refuse)
	drain(t, w)
	e.assertEvents(e.onlyPayout(), "reserved", "submitted", "outcome:rejected:response", "released")
	if bal := e.availableBalance(); bal != 2500 {
		t.Fatalf("available %d", bal)
	}
	if len(e.fake.Transfers()) != 0 {
		t.Fatal("refused transfer exists")
	}
}

// Wrong credentials are a refusal of the request, not of the transfer: the payout is retried and,
// once attempts run out, parked for a person rather than released.
func TestBadCredentialParksForReview(t *testing.T) {
	e := setup(t)
	e.dispatchedRun("batch-cred", 1, 2500)
	e.fake = paystacktest.New()
	t.Cleanup(e.fake.Close)
	client, _ := paystack.New(paystack.Config{BaseURL: e.fake.URL, SecretKey: "sk_test_wrong"})
	drain(t, e.workerWith(client, worker.Config{}))
	if s := e.payoutStates(); s["review_required"] != 1 {
		t.Fatalf("states %v", s)
	}
	if bal := e.availableBalance(); bal != 0 {
		t.Fatalf("released without proof: available %d", bal)
	}
}

// crashing wraps a provider and panics after the request reached Paystack, as a killed worker would.
type crashing struct{ worker.Provider }

func (c crashing) Initiate(ctx context.Context, tr paystack.Transfer) paystack.Result {
	c.Provider.Initiate(ctx, tr)
	panic("worker killed")
}

// A04: the worker dies after Paystack committed. After the lease, another worker records the
// attempt as recovered, reconciles and consumes once.
func TestA04CrashAfterEffect(t *testing.T) {
	e := setup(t)
	e.dispatchedRun("batch-a04", 1, 2500)
	healthy := e.worker(worker.Config{Lease: 50 * time.Millisecond})
	client, _ := paystack.New(paystack.Config{BaseURL: e.fake.URL, SecretKey: paystacktest.Secret})
	dying := e.workerWith(crashing{client}, worker.Config{Lease: 50 * time.Millisecond})
	func() {
		defer func() { _ = recover() }()
		_, _ = dying.SubmitOnce(context.Background())
	}()
	if s := e.payoutStates(); s["submitting"] != 1 {
		t.Fatalf("states after crash %v", s)
	}
	time.Sleep(80 * time.Millisecond)
	drain(t, healthy)
	e.assertEvents(e.onlyPayout(), "reserved", "submitted", "recovered", "late_outcome", "consumed")
	if len(e.fake.Transfers()) != 1 {
		t.Fatal("expected one transfer")
	}
	e.assertLedgerBalanced()
}

// SP-10 (execution side): two workers race over 300 payouts; each payout reaches Paystack once.
func TestSP10ConcurrentWorkers(t *testing.T) {
	e := setup(t)
	e.dispatchedRun("batch-sp10", 300, 1000)
	w1, w2 := e.worker(worker.Config{BatchSize: 1}), e.worker(worker.Config{BatchSize: 1})
	var wg sync.WaitGroup
	for _, w := range []*worker.Worker{w1, w2} {
		wg.Add(1)
		go func(w *worker.Worker) {
			defer wg.Done()
			for {
				n, err := w.SubmitOnce(context.Background())
				if err != nil {
					t.Error(err)
					return
				}
				if n == 0 {
					return
				}
			}
		}(w)
	}
	wg.Wait()
	if n := len(e.fake.Transfers()); n != 300 {
		t.Fatalf("transfers %d", n)
	}
	if s := e.payoutStates(); s["succeeded"] != 300 {
		t.Fatalf("states %v", s)
	}
	if n := e.count(`SELECT count(*) FROM payout_events WHERE kind = 'submitted'`); n != 300 {
		t.Fatalf("attempts %d", n)
	}
	e.assertLedgerBalanced()
}

// SP-06: bulk mode sends at most 100 transfers per request and paces requests.
func TestSP06BulkPacing(t *testing.T) {
	e := setup(t)
	e.dispatchedRun("batch-sp06", 250, 1000)
	interval := 150 * time.Millisecond
	w := e.worker(worker.Config{BatchSize: 100, BulkInterval: interval})
	for {
		n, err := w.SubmitOnce(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if n == 0 {
			break
		}
	}
	times, sizes := e.fake.Bulk()
	if !reflect.DeepEqual(sizes, []int{100, 100, 50}) {
		t.Fatalf("bulk sizes %v", sizes)
	}
	for i := 1; i < len(times); i++ {
		if gap := times[i].Sub(times[i-1]); gap < interval-10*time.Millisecond {
			t.Fatalf("bulk requests %v apart", gap)
		}
	}
	// One accepted bulk request settles nothing: every payout waits for its own outcome.
	if s := e.payoutStates(); s["provider_pending"] != 250 {
		t.Fatalf("states %v", s)
	}
	for ref := range e.fake.Transfers() {
		e.fake.SetStatus(ref, "success")
	}
	drain(t, w)
	if s := e.payoutStates(); s["succeeded"] != 250 {
		t.Fatalf("states %v", s)
	}
	e.assertLedgerBalanced()
}

// SP-08: some succeed, some stay unknown. The run is partially processed and unknown amounts stay held.
func TestSP08PartialProcessing(t *testing.T) {
	e := setup(t)
	run := e.dispatchedRun("batch-sp08", 4, 1000)
	w := e.worker(worker.Config{})
	e.fake.Arm(paystacktest.None, paystacktest.None, paystacktest.LoseResponse, paystacktest.LoseResponse)
	for i := 0; i < 4; i++ {
		if _, err := w.SubmitOnce(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	b := e.must(200, e.do(e.token("viewer", auth.FinanceViewer), "GET", "/v1/pay-runs/"+run, "", nil))
	if b["processing"] != "partially_processed" {
		t.Fatalf("run %v", b)
	}
	if bal := e.availableBalance(); bal != 0 {
		t.Fatalf("unknown outcomes released: available %d", bal)
	}
	rec := e.must(202, e.do(e.token("admin-1", admin...), "POST", "/v1/pay-runs/"+run+"/reconcile", "rec-sp08", nil))
	drain(t, w)
	r := e.must(200, e.do(e.token("viewer", auth.FinanceViewer), "GET", "/v1/reconciliation/runs/"+rec["reconciliationRunId"].(string), "", nil))
	if r["unresolved"].(float64) != 0 {
		t.Fatalf("reconciliation %v", r)
	}
	if b := e.must(200, e.do(e.token("viewer", auth.FinanceViewer), "GET", "/v1/pay-runs/"+run, "", nil)); b["processing"] != "completed" {
		t.Fatalf("run %v", b)
	}
}

// postWebhook signs and delivers one notification to the worker's receiver.
func postWebhook(t *testing.T, h http.Handler, event, reference, code, sig string) int {
	t.Helper()
	body, _ := json.Marshal(map[string]any{"event": event, "data": map[string]any{"reference": reference, "transfer_code": code, "status": event[len("transfer."):]}})
	if sig == "" {
		sig = paystacktest.SignWebhook(body)
	}
	req := httptest.NewRequest(http.MethodPost, "/v1/webhooks/paystack", bytes.NewReader(body))
	req.Header.Set("x-paystack-signature", sig)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec.Code
}

// SP-07: duplicated, reordered and contradictory notifications post each economic effect once.
func TestSP07Webhooks(t *testing.T) {
	e := setup(t)
	e.dispatchedRun("batch-sp07", 3, 1000)
	w := e.worker(worker.Config{})
	e.fake.NewTransferStatus("pending")
	for i := 0; i < 3; i++ {
		_, _ = w.SubmitOnce(context.Background())
	}
	h := worker.WebhookHandler(e.db, paystacktest.Secret)
	byRef := map[string]paystacktest.Transfer{}
	var refs []string
	for ref, tr := range e.fake.Transfers() {
		byRef[ref] = tr
		refs = append(refs, ref)
	}
	a, b, c := refs[0], refs[1], refs[2]
	if code := postWebhook(t, h, "transfer.success", a, byRef[a].Code, "00"); code != 401 {
		t.Fatalf("bad signature accepted: %d", code)
	}
	// a: success delivered twice. b: reversed arrives before success. c: failed, then a contradicting success.
	for _, n := range []struct{ ev, ref string }{
		{"transfer.success", a}, {"transfer.success", a},
		{"transfer.reversed", b}, {"transfer.success", b},
		{"transfer.failed", c}, {"transfer.success", c},
	} {
		if code := postWebhook(t, h, n.ev, n.ref, byRef[n.ref].Code, ""); code != 200 {
			t.Fatalf("webhook %s %s: %d", n.ev, n.ref, code)
		}
	}
	if n := e.count(`SELECT count(*) FROM webhook_inbox`); n != 5 {
		t.Fatalf("inbox rows %d (duplicate body must dedupe)", n)
	}
	if _, err := w.ProcessInboxOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	state := func(ref string) string {
		var s string
		_ = e.db.QueryRow(context.Background(), `SELECT state FROM payouts WHERE provider_reference = $1`, ref).Scan(&s)
		return s
	}
	if state(a) != "succeeded" || state(b) != "reversed" || state(c) != "review_required" {
		t.Fatalf("states a=%s b=%s c=%s", state(a), state(b), state(c))
	}
	if n := e.count(`SELECT count(*) FROM ledger_transactions WHERE event_type = 'consume'`); n != 1 {
		t.Fatalf("consume postings %d", n)
	}
	// a is spent; b came back; c was released on failure, then held again when Paystack contradicted it.
	if bal := e.availableBalance(); bal != 1000 {
		t.Fatalf("available %d", bal)
	}
	e.assertLedgerBalanced()
}

// A later reversal of a paid transfer adds a compensating entry; the consume entry stays.
func TestReversalAfterSuccess(t *testing.T) {
	e := setup(t)
	e.dispatchedRun("batch-rev", 1, 1000)
	w := e.worker(worker.Config{})
	drain(t, w)
	var ref, code string
	_ = e.db.QueryRow(context.Background(), `SELECT provider_reference, provider_transfer_code FROM payouts`).Scan(&ref, &code)
	h := worker.WebhookHandler(e.db, paystacktest.Secret)
	postWebhook(t, h, "transfer.reversed", ref, code, "")
	postWebhook(t, h, "transfer.success", ref, code, "") // stale, must not re-consume
	drain(t, w)
	if s := e.payoutStates(); s["reversed"] != 1 {
		t.Fatalf("states %v", s)
	}
	for kind, want := range map[string]int64{"consume": 1, "reverse": 1} {
		if n := e.count(`SELECT count(*) FROM ledger_transactions WHERE event_type = $1`, kind); n != want {
			t.Fatalf("%s postings %d", kind, n)
		}
	}
	if bal := e.availableBalance(); bal != 1000 {
		t.Fatalf("available %d", bal)
	}
}

// A notification naming a different transfer code than the one recorded moves nothing.
func TestWebhookTransferCodeMismatch(t *testing.T) {
	e := setup(t)
	e.dispatchedRun("batch-mm", 1, 1000)
	w := e.worker(worker.Config{})
	e.fake.NewTransferStatus("pending")
	_, _ = w.SubmitOnce(context.Background())
	var ref string
	_ = e.db.QueryRow(context.Background(), `SELECT provider_reference FROM payouts`).Scan(&ref)
	postWebhook(t, worker.WebhookHandler(e.db, paystacktest.Secret), "transfer.failed", ref, "TRF_forged", "")
	_, _ = w.ProcessInboxOnce(context.Background())
	if s := e.payoutStates(); s["provider_pending"] != 1 {
		t.Fatalf("states %v", s)
	}
	if bal := e.availableBalance(); bal != 0 {
		t.Fatalf("forged failure released funds: %d", bal)
	}
}

// SP-11 and A07: history and capacity reads report real records; a viewer of another tenant sees
// nothing; truncation is reported as incomplete.
func TestAuditReads(t *testing.T) {
	e := setup(t)
	e.dispatchedRun("batch-reads", 1, 2500)
	drain(t, e.worker(worker.Config{}))
	id := e.onlyPayout()
	v := e.token("auditor", viewer...)
	h := e.must(200, e.do(v, "GET", "/v1/payouts/"+id+"/history", "", nil))
	if h["complete"] != true || h["earningReference"] != "shift-0000" || h["amountMinor"] != "2500" || len(h["events"].([]any)) != 4 {
		t.Fatalf("history %v", h)
	}
	c := e.must(200, e.do(v, "GET", "/v1/payouts/"+id+"/capacity", "", nil))
	if c["payoutsInScope"].(float64) != 1 || c["availableMinor"] != "0" || c["committedMinor"] != "0" || c["consumedMinor"] != "2500" {
		t.Fatalf("capacity %v", c)
	}
	other := newTenant(t, e.db)
	other.srv = e.srv
	other.must(404, other.do(other.token("auditor", viewer...), "GET", "/v1/payouts/"+id+"/history", "", nil))
	e.must(403, e.do(e.token("maker", maker[0]), "GET", "/v1/payouts/"+id+"/history", "", nil))

	// Over 200 events: the read says it is incomplete rather than silently cutting.
	for i := 0; i < 200; i++ {
		if _, err := e.db.Exec(context.Background(), `INSERT INTO payout_events (payout_id, kind, attempt) VALUES ($1, 'late_outcome', 1)`, id); err != nil {
			t.Fatal(err)
		}
	}
	h = e.must(200, e.do(v, "GET", "/v1/payouts/"+id+"/history", "", nil))
	if h["complete"] != false || len(h["events"].([]any)) != 200 {
		t.Fatalf("truncated history complete=%v events=%d", h["complete"], len(h["events"].([]any)))
	}
}
