package paystack_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/mandateops/shiftpay-go/internal/paystack"
	"github.com/mandateops/shiftpay-go/internal/paystack/paystacktest"
)

var transfer = paystack.Transfer{Reference: "sp-ref1", RecipientCode: "RCP_abc123", AmountMinor: 2500, Currency: "ZAR"}

func client(t *testing.T, url string) *paystack.Client {
	t.Helper()
	c, err := paystack.New(paystack.Config{BaseURL: url, SecretKey: paystacktest.Secret})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestInitiateClassification(t *testing.T) {
	cases := []struct {
		name  string
		fault paystacktest.Fault
		twice bool
		want  paystack.Disposition
		ended paystack.EndedBy
	}{
		{"accepted", paystacktest.None, false, paystack.Accepted, paystack.EndedByResponse},
		{"refused", paystacktest.Refuse, false, paystack.Refused, paystack.EndedByResponse},
		{"lost reply", paystacktest.LoseResponse, false, paystack.Unknown, paystack.EndedByConnectionLost},
		{"server error", paystacktest.ServerError, false, paystack.Unknown, paystack.EndedByErrorStatus},
		{"reused reference", paystacktest.None, true, paystack.Unknown, paystack.EndedByErrorStatus},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := paystacktest.New()
			defer f.Close()
			c := client(t, f.URL)
			if tc.twice {
				c.Initiate(context.Background(), transfer)
			}
			f.Arm(tc.fault)
			r := c.Initiate(context.Background(), transfer)
			if r.Disposition != tc.want || r.EndedBy != tc.ended {
				t.Fatalf("got %s/%s, want %s/%s", r.Disposition, r.EndedBy, tc.want, tc.ended)
			}
		})
	}
}

// A 200 reply that does not echo the exact terms sent is not proof of anything.
func TestInitiateRejectsMismatchedEcho(t *testing.T) {
	for name, body := range map[string]string{
		"other amount":    `{"status":true,"data":{"reference":"sp-ref1","transfer_code":"TRF_1","status":"success","amount":9999,"currency":"ZAR"}}`,
		"other reference": `{"status":true,"data":{"reference":"sp-other","transfer_code":"TRF_1","status":"success","amount":2500,"currency":"ZAR"}}`,
		"no code":         `{"status":true,"data":{"reference":"sp-ref1","status":"success","amount":2500,"currency":"ZAR"}}`,
		"not json":        `<html>`,
	} {
		t.Run(name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(body)) }))
			defer srv.Close()
			r := client(t, srv.URL).Initiate(context.Background(), transfer)
			if r.Disposition != paystack.Unknown || r.EndedBy != paystack.EndedByInvalidResponse {
				t.Fatalf("got %s/%s", r.Disposition, r.EndedBy)
			}
		})
	}
}

func TestCredentialAndRateLimitRefusalsAreRetryable(t *testing.T) {
	for _, status := range []int{401, 403, 429} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(status) }))
		r := client(t, srv.URL).Initiate(context.Background(), transfer)
		srv.Close()
		if r.Disposition != paystack.Refused || !r.Retryable {
			t.Fatalf("%d: got %s retryable=%v", status, r.Disposition, r.Retryable)
		}
	}
}

func TestVerify(t *testing.T) {
	f := paystacktest.New()
	defer f.Close()
	c := client(t, f.URL)
	if _, err := c.Verify(context.Background(), transfer); !errors.Is(err, paystack.ErrNotFound) {
		t.Fatalf("unknown reference: %v", err)
	}
	c.Initiate(context.Background(), transfer)
	f.SetStatus(transfer.Reference, "reversed")
	r, err := c.Verify(context.Background(), transfer)
	if err != nil || r.Disposition != paystack.Accepted || r.Status != "reversed" {
		t.Fatalf("verify %+v %v", r, err)
	}
}

func TestNewRefusesLiveKeysAndBadURLs(t *testing.T) {
	if _, err := paystack.New(paystack.Config{BaseURL: "https://api.paystack.co", SecretKey: "sk_live_x"}); err == nil {
		t.Fatal("live key accepted without AllowLive")
	}
	for _, u := range []string{"", "ftp://x", "https://", "file:///etc/passwd"} {
		if _, err := paystack.New(paystack.Config{BaseURL: u, SecretKey: paystacktest.Secret}); err == nil {
			t.Fatalf("base URL %q accepted", u)
		}
	}
}

func TestParseWebhook(t *testing.T) {
	body := []byte(`{"event":"transfer.success","data":{"reference":"sp-ref1","transfer_code":"TRF_1","status":"success"}}`)
	ev, err := paystack.ParseWebhook(paystacktest.Secret, body, paystacktest.SignWebhook(body))
	if err != nil || ev.Reference != "sp-ref1" || ev.Type != "transfer.success" {
		t.Fatalf("%+v %v", ev, err)
	}
	for name, sig := range map[string]string{"empty": "", "not hex": "zz", "other body": paystacktest.SignWebhook([]byte("{}"))} {
		if _, err := paystack.ParseWebhook(paystacktest.Secret, body, sig); !errors.Is(err, paystack.ErrBadSignature) {
			t.Fatalf("%s signature accepted: %v", name, err)
		}
	}
}
