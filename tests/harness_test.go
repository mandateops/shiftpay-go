// Integration tests against real PostgreSQL. TEST_DATABASE_URL names an admin connection; each test
// gets its own database cloned from a migrated template. Without it the tests are skipped.
package tests

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mandateops/shiftpay-go/internal/api"
	"github.com/mandateops/shiftpay-go/internal/auth"
	"github.com/mandateops/shiftpay-go/internal/domain"
	"github.com/mandateops/shiftpay-go/internal/migrations"
	"github.com/mandateops/shiftpay-go/internal/payout"
	"github.com/mandateops/shiftpay-go/internal/paystack"
	"github.com/mandateops/shiftpay-go/internal/paystack/paystacktest"
	"github.com/mandateops/shiftpay-go/internal/worker"
)

var secret = []byte("test-secret-test-secret-test-secret!!")

const template = "shiftpay_test_template"

var (
	templateOnce sync.Once
	templateErr  error
)

func adminURL(t *testing.T) string {
	u := os.Getenv("TEST_DATABASE_URL")
	if u == "" {
		t.Skip("TEST_DATABASE_URL not set")
	}
	return u
}

func withDatabase(raw, name string) string {
	u, _ := url.Parse(raw)
	u.Path = "/" + name
	return u.String()
}

// freshDatabase clones the migrated template into a database owned by this test.
func freshDatabase(t *testing.T) *pgxpool.Pool {
	admin := adminURL(t)
	ctx := context.Background()
	templateOnce.Do(func() { templateErr = buildTemplate(ctx, admin) })
	if templateErr != nil {
		t.Fatal(templateErr)
	}
	name := "t_" + strings.ToLower(domain.NewID("db")[3:19])
	ap, err := pgxpool.New(ctx, admin)
	if err != nil {
		t.Fatal(err)
	}
	defer ap.Close()
	if _, err := ap.Exec(ctx, `CREATE DATABASE `+name+` TEMPLATE `+template); err != nil {
		t.Fatal(err)
	}
	db, err := pgxpool.New(ctx, withDatabase(admin, name))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		db.Close()
		if cp, err := pgxpool.New(context.Background(), admin); err == nil {
			_, _ = cp.Exec(context.Background(), `DROP DATABASE IF EXISTS `+name+` WITH (FORCE)`)
			cp.Close()
		}
	})
	return db
}

func buildTemplate(ctx context.Context, admin string) error {
	ap, err := pgxpool.New(ctx, admin)
	if err != nil {
		return err
	}
	defer ap.Close()
	if _, err := ap.Exec(ctx, `DROP DATABASE IF EXISTS `+template+` WITH (FORCE)`); err != nil {
		return err
	}
	if _, err := ap.Exec(ctx, `CREATE DATABASE `+template); err != nil {
		return err
	}
	tp, err := pgxpool.New(ctx, withDatabase(admin, template))
	if err != nil {
		return err
	}
	defer tp.Close()
	return migrations.Up(ctx, tp)
}

type env struct {
	t      *testing.T
	srv    *httptest.Server
	db     *pgxpool.Pool
	tenant string
	fake   *paystacktest.Fake
}

// fastPolicy keeps every delay at zero so tests drive the worker deterministically.
var fastPolicy = payout.Policy{RetryDelay: 0, CheckDelay: 0, MaxAttempts: 3, MaxChecks: 3}

func setup(t *testing.T) *env { return newTenant(t, freshDatabase(t)) }

func setupWith(t *testing.T, cfg api.Config) *env { return newTenantWith(t, freshDatabase(t), cfg) }

func newTenant(t *testing.T, db *pgxpool.Pool) *env {
	return newTenantWith(t, db, api.Config{ManualDeposits: true})
}

func newTenantWith(t *testing.T, db *pgxpool.Pool, cfg api.Config) *env {
	tenant := domain.NewID("ten")
	if _, err := db.Exec(context.Background(), `INSERT INTO tenants (id) VALUES ($1)`, tenant); err != nil {
		t.Fatal(err)
	}
	s := &api.Server{DB: db, Auth: auth.JWT{Secret: secret}, Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
		Cfg: cfg}
	hs := httptest.NewServer(s.Router())
	t.Cleanup(hs.Close)
	return &env{t: t, srv: hs, db: db, tenant: tenant}
}

// worker returns a worker wired to this test's fake Paystack.
func (e *env) worker(cfg worker.Config) *worker.Worker {
	if e.fake == nil {
		e.fake = paystacktest.New()
		e.t.Cleanup(e.fake.Close)
	}
	client, err := paystack.New(paystack.Config{BaseURL: e.fake.URL, SecretKey: paystacktest.Secret, Timeout: 2 * time.Second})
	if err != nil {
		e.t.Fatal(err)
	}
	return e.workerWith(client, cfg)
}

func (e *env) workerWith(p worker.Provider, cfg worker.Config) *worker.Worker {
	if cfg.Policy == (payout.Policy{}) {
		cfg.Policy = fastPolicy
	}
	if cfg.Lease == 0 {
		cfg.Lease = 30 * time.Second
	}
	return worker.New(e.db, p, cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
}

func (e *env) token(sub string, roles ...auth.Role) string {
	tok, err := auth.Sign(secret, auth.Principal{Subject: sub, Tenant: e.tenant, Roles: roles}, time.Hour)
	if err != nil {
		e.t.Fatal(err)
	}
	return tok
}

var (
	maker    = []auth.Role{auth.FinanceMaker, auth.FinanceViewer}
	approver = []auth.Role{auth.FinanceApprover}
	admin    = []auth.Role{auth.FinanceAdmin}
	viewer   = []auth.Role{auth.AuditViewer}
)

type response struct {
	status int
	body   map[string]any
}

func (e *env) do(tok, method, path, key string, body any) response {
	e.t.Helper()
	var rd io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		rd = bytes.NewReader(b)
	}
	req, _ := http.NewRequest(method, e.srv.URL+path, rd)
	req.Header.Set("Authorization", "Bearer "+tok)
	req.Header.Set("Content-Type", "application/json")
	if key != "" {
		req.Header.Set("Idempotency-Key", "idem-"+key)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		e.t.Fatal(err)
	}
	defer res.Body.Close()
	out := map[string]any{}
	_ = json.NewDecoder(res.Body).Decode(&out)
	return response{res.StatusCode, out}
}

func (e *env) must(want int, r response) map[string]any {
	e.t.Helper()
	if r.status != want {
		e.t.Fatalf("status %d, want %d: %v", r.status, want, r.body)
	}
	return r.body
}

type party struct{ workers, recipients []string }

// recipients creates n verified recipients (a maker creates them, a different approver verifies).
func (e *env) recipients(n int) party {
	mk, ap := e.token("maker-1", maker...), e.token("approver-1", approver...)
	var p party
	for i := 0; i < n; i++ {
		w := fmt.Sprintf("worker-%04d", i)
		b := e.must(201, e.do(mk, "POST", "/v1/recipients", "rcp-"+w, map[string]any{
			"externalWorkerId": w, "displayName": "Worker " + strconv.Itoa(i), "country": "ZA", "currency": "ZAR",
			"bankAccountToken": fmt.Sprintf("RCP_%08d", i), "bankCode": "250655"}))
		id := b["recipientId"].(string)
		e.must(200, e.do(ap, "POST", "/v1/recipients/"+id+"/verify", "verify-"+id, nil))
		p.workers, p.recipients = append(p.workers, w), append(p.recipients, id)
	}
	return p
}

func payRunBody(batch string, p party, amount func(i int) int64) map[string]any {
	items := []map[string]any{}
	for i := range p.workers {
		items = append(items, map[string]any{"externalWorkerId": p.workers[i], "recipientId": p.recipients[i],
			"amountMinor": strconv.FormatInt(amount(i), 10), "earningReference": fmt.Sprintf("shift-%04d", i)})
	}
	return map[string]any{"externalBatchId": batch, "currency": "ZAR", "items": items}
}

func flat(v int64) func(int) int64 { return func(int) int64 { return v } }

func (e *env) deposit(amount int64) {
	e.must(201, e.do(e.token("admin-1", admin...), "POST", "/v1/funding/deposits", domain.NewID("dep"),
		map[string]any{"currency": "ZAR", "amountMinor": strconv.FormatInt(amount, 10), "reference": domain.NewID("dep")}))
}

// approvedRun creates, validates, submits and approves a run, returning its ID.
func (e *env) approvedRun(body map[string]any) string {
	mk, ap := e.token("maker-1", maker...), e.token("approver-1", approver...)
	id := e.must(201, e.do(mk, "POST", "/v1/pay-runs", "create-"+body["externalBatchId"].(string), body))["payRunId"].(string)
	e.must(200, e.do(mk, "POST", "/v1/pay-runs/"+id+"/validate", "val-"+id, nil))
	hash := e.must(200, e.do(mk, "POST", "/v1/pay-runs/"+id+"/submit", "sub-"+id, nil))["manifestHash"]
	b := e.must(202, e.do(ap, "POST", "/v1/pay-runs/"+id+"/approve", "apr-"+id, map[string]any{"manifestHash": hash, "approvalReason": "week 45"}))
	if b["state"] != "approved" {
		e.t.Fatalf("not approved: %v", b)
	}
	return id
}

// dispatchedRun funds, approves and dispatches a run of n items of amount each.
func (e *env) dispatchedRun(batch string, n int, amount int64) string {
	p := e.recipients(n)
	e.deposit(int64(n) * amount)
	id := e.approvedRun(payRunBody(batch, p, flat(amount)))
	e.must(202, e.do(e.token("admin-1", admin...), "POST", "/v1/pay-runs/"+id+"/dispatch", "dispatch-"+id, nil))
	return id
}

func (e *env) count(q string, args ...any) int64 {
	e.t.Helper()
	var n int64
	if err := e.db.QueryRow(context.Background(), q, args...).Scan(&n); err != nil {
		e.t.Fatal(err)
	}
	return n
}

func (e *env) payoutStates() map[string]int64 {
	rows, err := e.db.Query(context.Background(), `SELECT state, count(*) FROM payouts GROUP BY state`)
	if err != nil {
		e.t.Fatal(err)
	}
	defer rows.Close()
	out := map[string]int64{}
	for rows.Next() {
		var s string
		var n int64
		_ = rows.Scan(&s, &n)
		out[s] = n
	}
	return out
}

func (e *env) availableBalance() int64 {
	return e.count(`SELECT coalesce(sum(CASE direction WHEN 'debit' THEN amount_minor ELSE -amount_minor END), 0)
		FROM ledger_entries le JOIN ledger_accounts a ON a.id = le.account_id WHERE a.tenant_id = $1 AND a.kind = 'available'`, e.tenant)
}

func (e *env) assertLedgerBalanced() {
	e.t.Helper()
	if n := e.count(`SELECT count(*) FROM (SELECT transaction_id FROM ledger_entries GROUP BY transaction_id
		HAVING sum(CASE direction WHEN 'debit' THEN amount_minor ELSE -amount_minor END) <> 0) x`); n != 0 {
		e.t.Fatalf("%d unbalanced ledger transactions", n)
	}
}

// drain runs the worker's passes until none finds work.
func drain(t *testing.T, w *worker.Worker) {
	t.Helper()
	ctx := context.Background()
	for i := 0; i < 1000; i++ {
		busy := 0
		for _, pass := range []func(context.Context) (int, error){w.SubmitOnce, w.ReconcileOnce, w.ProcessInboxOnce} {
			n, err := pass(ctx)
			if err != nil {
				t.Fatal(err)
			}
			busy += n
		}
		if busy == 0 {
			return
		}
	}
	t.Fatal("worker did not go idle")
}

func (e *env) onlyPayout() string {
	var id string
	if err := e.db.QueryRow(context.Background(), `SELECT id FROM payouts`).Scan(&id); err != nil {
		e.t.Fatal(err)
	}
	return id
}

// eventKinds lists a payout's history as kind[:result][:endedBy].
func (e *env) eventKinds(payoutID string) []string {
	rows, err := e.db.Query(context.Background(), `SELECT kind || coalesce(':' || result, '') || coalesce(':' || ended_by, '')
		FROM payout_events WHERE payout_id = $1 ORDER BY seq`, payoutID)
	if err != nil {
		e.t.Fatal(err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var k string
		_ = rows.Scan(&k)
		out = append(out, k)
	}
	return out
}
