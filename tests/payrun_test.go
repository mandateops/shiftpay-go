package tests

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"testing"

	"github.com/mandateops/shiftpay-go/internal/api"
	"github.com/mandateops/shiftpay-go/internal/auth"
	"github.com/mandateops/shiftpay-go/internal/migrations"
)

// SP-01: 500 approved earnings give exactly 500 items, total equals the sum, manifest is reproducible.
func TestSP01Import500(t *testing.T) {
	e := setup(t)
	p := e.recipients(500)
	var want int64
	body := payRunBody("shift-week-2026-W45", p, func(i int) int64 { a := int64(150000 + i*37); want += a; return a })
	mk := e.token("maker-1", maker...)
	b := e.must(201, e.do(mk, "POST", "/v1/pay-runs", "create-sp01", body))
	id := b["payRunId"].(string)
	if b["count"].(float64) != 500 || b["totalMinor"] != strconv.FormatInt(want, 10) {
		t.Fatalf("bad totals %v", b)
	}
	v1 := e.must(200, e.do(mk, "POST", "/v1/pay-runs/"+id+"/validate", "val-1-"+id, nil))
	v2 := e.must(200, e.do(mk, "POST", "/v1/pay-runs/"+id+"/validate", "val-2-"+id, nil))
	if v1["manifestHash"] == nil || v1["manifestHash"] != v2["manifestHash"] {
		t.Fatalf("manifest not reproducible: %v vs %v", v1, v2)
	}
	if n := e.count(`SELECT count(*) FROM pay_run_items WHERE run_id = $1`, id); n != 500 {
		t.Fatalf("items %d", n)
	}
	if s := e.count(`SELECT sum(amount_minor) FROM pay_run_items WHERE run_id = $1`, id); s != want {
		t.Fatalf("sum %d want %d", s, want)
	}
	// Pagination returns every item exactly once.
	seen := map[string]bool{}
	cursor := ""
	for {
		page := e.must(200, e.do(mk, "GET", "/v1/pay-runs/"+id+"/items?cursor="+cursor, "", nil))
		for _, it := range page["items"].([]any) {
			seen[it.(map[string]any)["itemId"].(string)] = true
		}
		next, ok := page["nextCursor"].(string)
		if !ok {
			break
		}
		cursor = next
	}
	if len(seen) != 500 {
		t.Fatalf("paged %d items", len(seen))
	}
}

// SP-02: the same batch and body, under the same or a new key, is the same run with no reservation.
func TestSP02ResubmitSameBatch(t *testing.T) {
	e := setup(t)
	body := payRunBody("batch-sp02", e.recipients(3), flat(1000))
	mk := e.token("maker-1", maker...)
	a := e.must(201, e.do(mk, "POST", "/v1/pay-runs", "key-sp02-a", body))
	b := e.must(201, e.do(mk, "POST", "/v1/pay-runs", "key-sp02-a", body))
	c := e.must(201, e.do(mk, "POST", "/v1/pay-runs", "key-sp02-b", body))
	if a["payRunId"] != b["payRunId"] || a["payRunId"] != c["payRunId"] {
		t.Fatalf("expected one run: %v %v %v", a, b, c)
	}
	if n := e.count(`SELECT count(*) FROM pay_runs`); n != 1 {
		t.Fatalf("runs %d", n)
	}
	if n := e.count(`SELECT count(*) FROM ledger_transactions WHERE event_type = 'reserve'`); n != 0 {
		t.Fatalf("unexpected reservations %d", n)
	}
}

// SP-03: the same key or batch with a changed amount is a conflict and changes nothing.
func TestSP03SameKeyChangedBody(t *testing.T) {
	e := setup(t)
	p := e.recipients(2)
	mk := e.token("maker-1", maker...)
	e.must(201, e.do(mk, "POST", "/v1/pay-runs", "key-sp03", payRunBody("batch-sp03", p, flat(1000))))
	e.must(409, e.do(mk, "POST", "/v1/pay-runs", "key-sp03", payRunBody("batch-sp03", p, flat(9999))))
	e.must(409, e.do(mk, "POST", "/v1/pay-runs", "key-sp03-other", payRunBody("batch-sp03", p, flat(9999))))
	if s := e.count(`SELECT sum(amount_minor) FROM pay_run_items`); s != 2000 {
		t.Fatalf("mutated: sum %d", s)
	}
}

// SP-04 and SP-10 (admission side): many concurrent dispatches of one run under different keys
// give exactly one payout, one reservation and one submission job per item.
func TestSP04ConcurrentDispatch(t *testing.T) {
	e := setup(t)
	p := e.recipients(20)
	e.deposit(1_000_000)
	id := e.approvedRun(payRunBody("batch-sp04", p, flat(5000)))
	var wg sync.WaitGroup
	codes := make([]int, 200)
	// At most 50 connections in flight: macOS's default listen backlog resets larger bursts.
	slots := make(chan struct{}, 50)
	for i := range codes {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			slots <- struct{}{}
			defer func() { <-slots }()
			// Half are one admin retrying one key; half are other admins with their own keys.
			key, who := "dispatch-shared", "admin-retrying"
			if i%2 == 1 {
				key, who = fmt.Sprintf("dispatch-%d", i), fmt.Sprintf("admin-%d", i)
			}
			codes[i] = e.do(e.token(who, admin...), "POST", "/v1/pay-runs/"+id+"/dispatch", key, nil).status
		}(i)
	}
	wg.Wait()
	for _, c := range codes {
		if c != 202 {
			t.Fatalf("dispatch codes include %d", c)
		}
	}
	for q, want := range map[string]int64{
		`SELECT count(*) FROM payouts`:                                          20,
		`SELECT count(*) FROM ledger_transactions WHERE event_type = 'reserve'`: 20,
		`SELECT count(*) FROM outbox`:                                           20,
		`SELECT count(DISTINCT provider_reference) FROM payouts`:                20,
	} {
		if n := e.count(q); n != want {
			t.Fatalf("%s = %d, want %d", q, n, want)
		}
	}
	if bal := e.availableBalance(); bal != 1_000_000-20*5000 {
		t.Fatalf("available %d", bal)
	}
	e.assertLedgerBalanced()
}

// Two runs competing for one balance: exactly one dispatches and the balance never goes negative.
func TestDispatchNoOverspend(t *testing.T) {
	e := setup(t)
	p := e.recipients(4)
	e.deposit(25_000)
	r1 := e.approvedRun(payRunBody("batch-os-1", party{p.workers[:2], p.recipients[:2]}, flat(10_000)))
	r2 := e.approvedRun(payRunBody("batch-os-2", party{p.workers[2:], p.recipients[2:]}, flat(10_000)))
	var wg sync.WaitGroup
	codes := make([]int, 2)
	for i, id := range []string{r1, r2} {
		wg.Add(1)
		go func(i int, id string) {
			defer wg.Done()
			codes[i] = e.do(e.token("admin-1", admin...), "POST", "/v1/pay-runs/"+id+"/dispatch", "d-"+id, nil).status
		}(i, id)
	}
	wg.Wait()
	if !((codes[0] == 202 && codes[1] == 422) || (codes[0] == 422 && codes[1] == 202)) {
		t.Fatalf("exactly one dispatch should succeed: %v", codes)
	}
	if bal := e.availableBalance(); bal != 5_000 {
		t.Fatalf("available balance %d", bal)
	}
	e.assertLedgerBalanced()
}

// SP-09: a bank change after approval blocks dispatch; nothing is reserved or redirected.
func TestSP09BankChangeAfterApproval(t *testing.T) {
	e := setup(t)
	p := e.recipients(2)
	e.deposit(100_000)
	id := e.approvedRun(payRunBody("batch-sp09", p, flat(1000)))
	e.must(201, e.do(e.token("maker-1", maker...), "POST", "/v1/recipients", "rcp-change-1", map[string]any{"externalWorkerId": p.workers[0],
		"displayName": "Worker 0", "country": "ZA", "currency": "ZAR", "bankAccountToken": "RCP_attacker9", "bankCode": "250655"}))
	e.must(409, e.do(e.token("admin-1", admin...), "POST", "/v1/pay-runs/"+id+"/dispatch", "d-sp09", nil))
	if n := e.count(`SELECT count(*) FROM payouts`); n != 0 {
		t.Fatalf("payouts created %d", n)
	}
}

// Maker-checker on runs and bank details; approvals bind to the exact manifest hash.
func TestMakerChecker(t *testing.T) {
	e := setup(t)
	both := e.token("maker-1", auth.FinanceMaker, auth.FinanceApprover)
	r := e.must(201, e.do(both, "POST", "/v1/recipients", "rcp-self", map[string]any{"externalWorkerId": "w1", "displayName": "W",
		"country": "ZA", "currency": "ZAR", "bankAccountToken": "RCP_selfie1", "bankCode": "250655"}))
	e.must(403, e.do(both, "POST", "/v1/recipients/"+r["recipientId"].(string)+"/verify", "v-self", nil))
	e.must(200, e.do(e.token("approver-1", approver...), "POST", "/v1/recipients/"+r["recipientId"].(string)+"/verify", "v-other", nil))

	p := party{[]string{"w1"}, []string{r["recipientId"].(string)}}
	id := e.must(201, e.do(both, "POST", "/v1/pay-runs", "c-self", payRunBody("batch-self", p, flat(100))))["payRunId"].(string)
	e.must(200, e.do(both, "POST", "/v1/pay-runs/"+id+"/validate", "val-self", nil))
	hash := e.must(200, e.do(both, "POST", "/v1/pay-runs/"+id+"/submit", "sub-self", nil))["manifestHash"]
	e.must(403, e.do(both, "POST", "/v1/pay-runs/"+id+"/approve", "a-self", map[string]any{"manifestHash": hash, "approvalReason": "x"}))
	ap := e.token("approver-1", approver...)
	e.must(409, e.do(ap, "POST", "/v1/pay-runs/"+id+"/approve", "a-bad", map[string]any{"manifestHash": "sha256:bogus", "approvalReason": "x"}))
	e.must(202, e.do(ap, "POST", "/v1/pay-runs/"+id+"/approve", "a-good", map[string]any{"manifestHash": hash, "approvalReason": "x"}))
}

// Runs above the threshold need two distinct approvers before they are approved.
func TestTwoPersonApproval(t *testing.T) {
	e := setupWith(t, api.Config{TwoPersonThresholdMinor: 1000, ManualDeposits: true})
	p := e.recipients(1)
	mk := e.token("maker-1", maker...)
	id := e.must(201, e.do(mk, "POST", "/v1/pay-runs", "c-2p", payRunBody("batch-2p", p, flat(5000))))["payRunId"].(string)
	e.must(200, e.do(mk, "POST", "/v1/pay-runs/"+id+"/validate", "val-2p", nil))
	hash := e.must(200, e.do(mk, "POST", "/v1/pay-runs/"+id+"/submit", "sub-2p", nil))["manifestHash"]
	approve := func(who string) map[string]any {
		return e.must(202, e.do(e.token(who, approver...), "POST", "/v1/pay-runs/"+id+"/approve", "a-"+who, map[string]any{"manifestHash": hash, "approvalReason": "x"}))
	}
	if b := approve("approver-1"); b["state"] != "pending_approval" || b["approvals"].(float64) != 1 {
		t.Fatalf("first approval %v", b)
	}
	if b := approve("approver-1"); b["state"] != "pending_approval" {
		t.Fatalf("same approver twice must not count twice: %v", b)
	}
	if b := approve("approver-2"); b["state"] != "approved" {
		t.Fatalf("second approver %v", b)
	}
}

// Tenant isolation and role checks.
func TestTenantIsolationAndRBAC(t *testing.T) {
	a := setup(t)
	p := a.recipients(1)
	id := a.must(201, a.do(a.token("maker-1", maker...), "POST", "/v1/pay-runs", "c-iso", payRunBody("batch-iso", p, flat(100))))["payRunId"].(string)

	b := newTenant(t, a.db)
	b.srv = a.srv // same API, token for another tenant
	for _, path := range []string{"/v1/pay-runs/" + id, "/v1/recipients/" + p.recipients[0], "/v1/pay-runs/" + id + "/items"} {
		if st := b.do(b.token("viewer", auth.FinanceViewer), "GET", path, "", nil).status; st != 404 && !(st == 200 && path == "/v1/pay-runs/"+id+"/items") {
			t.Fatalf("cross-tenant read %s status %d", path, st)
		}
	}
	if items := b.must(200, b.do(b.token("viewer", auth.FinanceViewer), "GET", "/v1/pay-runs/"+id+"/items", "", nil))["items"].([]any); len(items) != 0 {
		t.Fatal("cross-tenant items leaked")
	}
	b.must(404, b.do(b.token("approver-x", approver...), "POST", "/v1/recipients/"+p.recipients[0]+"/verify", "v-iso", nil))
	b.must(404, b.do(b.token("maker-x", maker...), "POST", "/v1/pay-runs/"+id+"/validate", "x-iso", nil))
	a.must(403, a.do(a.token("viewer", auth.FinanceViewer), "POST", "/v1/pay-runs/"+id+"/dispatch", "d-rbac", nil))
	a.must(401, a.do("not-a-token", "GET", "/v1/pay-runs/"+id, "", nil))
	a.must(400, a.do(a.token("maker-1", maker...), "POST", "/v1/pay-runs", "", payRunBody("batch-nokey", p, flat(100))))
}

// Ledger and history rows are append-only at the database level.
func TestAppendOnly(t *testing.T) {
	e := setup(t)
	e.deposit(500)
	ctx := context.Background()
	for _, q := range []string{`UPDATE ledger_entries SET amount_minor = 1`, `DELETE FROM ledger_transactions`, `DELETE FROM audit_events`} {
		if _, err := e.db.Exec(ctx, q); err == nil {
			t.Fatalf("%s should fail", q)
		}
	}
	// A hand-written unbalanced transaction is refused at commit.
	tx, _ := e.db.Begin(ctx)
	_, _ = tx.Exec(ctx, `INSERT INTO ledger_transactions (id, tenant_id, event_type, business_ref, post_key) VALUES ('ltx_bad', $1, 'x', 'x', 'x')`, e.tenant)
	_, _ = tx.Exec(ctx, `INSERT INTO ledger_entries (transaction_id, account_id, direction, amount_minor) SELECT 'ltx_bad', id, 'debit', 5 FROM ledger_accounts LIMIT 1`)
	if err := tx.Commit(ctx); err == nil {
		t.Fatal("unbalanced transaction committed")
	}
}

// Migrations roll down and up again cleanly.
func TestMigrationsDownUp(t *testing.T) {
	db := freshDatabase(t)
	ctx := context.Background()
	if err := migrations.Down(ctx, db); err != nil {
		t.Fatal(err)
	}
	if v, _ := migrations.Current(ctx, db); v != 0 {
		t.Fatalf("version after down %d", v)
	}
	if err := migrations.Up(ctx, db); err != nil {
		t.Fatal(err)
	}
	if v, _ := migrations.Current(ctx, db); v != migrations.Latest {
		t.Fatalf("version after up %d", v)
	}
}
