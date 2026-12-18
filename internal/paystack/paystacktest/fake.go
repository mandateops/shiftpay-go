// Package paystacktest is an in-process stand-in for Paystack's transfer API, for tests.
//
// It keeps Paystack's rules that matter to ShiftPay: a reference is accepted once and a reused
// reference is refused with "Duplicate Transaction Reference"; a bulk request holds at most 100
// transfers; verify returns 404 for an unknown reference. Faults are armed per request.
package paystacktest

import (
	"crypto/hmac"
	"crypto/sha512"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"time"
)

// Secret is the test-mode key the fake accepts.
const Secret = "sk_test_fake_secret_key"

// Fault is what the fake does to the next transfer request.
type Fault int

const (
	// None answers normally.
	None Fault = iota
	// Refuse declines the request without creating a transfer.
	Refuse
	// LoseResponse creates the transfer, then drops the connection before replying.
	LoseResponse
	// ServerError answers 500 without creating a transfer.
	ServerError
)

// Transfer is one transfer the fake holds.
type Transfer struct {
	Reference string
	Recipient string
	Amount    int64
	Currency  string
	Code      string
	Status    string
}

// Fake is a running stand-in. Its zero value is not usable; call New.
type Fake struct {
	*httptest.Server
	mu        sync.Mutex
	transfers map[string]*Transfer
	faults    []Fault
	status    string // status given to new single transfers
	bulkTimes []time.Time
	bulkSizes []int
	seq       int
}

// New starts a fake whose new single transfers report status "success".
func New() *Fake {
	f := &Fake{transfers: map[string]*Transfer{}, status: "success"}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /transfer", f.single)
	mux.HandleFunc("POST /transfer/bulk", f.bulk)
	mux.HandleFunc("GET /transfer/verify/{reference}", f.verify)
	f.Server = httptest.NewServer(f.authorised(mux))
	return f
}

// Arm queues faults for the next transfer requests, in order.
func (f *Fake) Arm(faults ...Fault) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.faults = append(f.faults, faults...)
}

// NewTransferStatus sets the status reported for transfers created from now on.
func (f *Fake) NewTransferStatus(status string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.status = status
}

// SetStatus changes a held transfer's status, as Paystack does when it settles or reverses one.
func (f *Fake) SetStatus(reference, status string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.transfers[reference].Status = status
}

// Transfers returns a copy of every transfer held.
func (f *Fake) Transfers() map[string]Transfer {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make(map[string]Transfer, len(f.transfers))
	for k, v := range f.transfers {
		out[k] = *v
	}
	return out
}

// Bulk returns the time and size of every bulk request received.
func (f *Fake) Bulk() ([]time.Time, []int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]time.Time(nil), f.bulkTimes...), append([]int(nil), f.bulkSizes...)
}

func (f *Fake) authorised(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+Secret {
			reply(w, 401, map[string]any{"status": false, "message": "Invalid key"})
			return
		}
		next.ServeHTTP(w, r)
	})
}

func reply(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func (f *Fake) nextFault() Fault {
	if len(f.faults) == 0 {
		return None
	}
	fault := f.faults[0]
	f.faults = f.faults[1:]
	return fault
}

type transferRequest struct {
	Amount    int64  `json:"amount"`
	Currency  string `json:"currency"`
	Recipient string `json:"recipient"`
	Reference string `json:"reference"`
}

// create stores a transfer; it reports false when the reference is already taken. Caller holds mu.
func (f *Fake) create(req transferRequest, status string) (*Transfer, bool) {
	if _, taken := f.transfers[req.Reference]; taken {
		return nil, false
	}
	f.seq++
	t := &Transfer{Reference: req.Reference, Recipient: req.Recipient, Amount: req.Amount, Currency: req.Currency,
		Code: fmt.Sprintf("TRF_%06d", f.seq), Status: status}
	f.transfers[req.Reference] = t
	return t, true
}

func data(t *Transfer) map[string]any {
	return map[string]any{"reference": t.Reference, "transfer_code": t.Code, "status": t.Status, "amount": t.Amount, "currency": t.Currency}
}

func (f *Fake) single(w http.ResponseWriter, r *http.Request) {
	var req transferRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Reference == "" || req.Amount <= 0 || !strings.HasPrefix(req.Recipient, "RCP_") {
		reply(w, 400, map[string]any{"status": false, "message": "Invalid request"})
		return
	}
	f.mu.Lock()
	fault := f.nextFault()
	switch fault {
	case Refuse:
		f.mu.Unlock()
		reply(w, 400, map[string]any{"status": false, "message": "Transfer declined"})
		return
	case ServerError:
		f.mu.Unlock()
		reply(w, 500, map[string]any{"status": false, "message": "Internal error"})
		return
	}
	t, ok := f.create(req, f.status)
	var body map[string]any
	if ok {
		body = data(t)
	}
	f.mu.Unlock()
	if !ok {
		reply(w, 400, map[string]any{"status": false, "message": "Duplicate Transaction Reference"})
		return
	}
	if fault == LoseResponse {
		dropConnection(w)
		return
	}
	reply(w, 200, map[string]any{"status": true, "message": "Transfer has been queued", "data": body})
}

func dropConnection(w http.ResponseWriter) {
	conn, _, err := http.NewResponseController(w).Hijack()
	if err == nil {
		_ = conn.Close()
	}
}

// MaxBulk mirrors Paystack's documented limit.
const MaxBulk = 100

func (f *Fake) bulk(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Currency  string            `json:"currency"`
		Transfers []transferRequest `json:"transfers"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || len(req.Transfers) == 0 || len(req.Transfers) > MaxBulk {
		reply(w, 400, map[string]any{"status": false, "message": "Invalid bulk request"})
		return
	}
	f.mu.Lock()
	f.bulkTimes = append(f.bulkTimes, time.Now())
	f.bulkSizes = append(f.bulkSizes, len(req.Transfers))
	var out []map[string]any
	for _, tr := range req.Transfers {
		tr.Currency = req.Currency
		if t, ok := f.create(tr, "received"); ok {
			d := data(t)
			delete(d, "currency") // Paystack's bulk reply omits per-item currency
			out = append(out, d)
		}
	}
	f.mu.Unlock()
	reply(w, 200, map[string]any{"status": true, "message": "Transfers queued", "data": out})
}

func (f *Fake) verify(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	t, ok := f.transfers[r.PathValue("reference")]
	var body map[string]any
	if ok {
		body = data(t)
	}
	f.mu.Unlock()
	if !ok {
		reply(w, 404, map[string]any{"status": false, "message": "Transfer not found"})
		return
	}
	reply(w, 200, map[string]any{"status": true, "message": "Transfer retrieved", "data": body})
}

// SignWebhook returns the x-paystack-signature for body.
func SignWebhook(body []byte) string {
	mac := hmac.New(sha512.New, []byte(Secret))
	mac.Write(body)
	return hex.EncodeToString(mac.Sum(nil))
}
