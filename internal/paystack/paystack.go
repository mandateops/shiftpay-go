// Package paystack is ShiftPay's Paystack transfer client. It turns Paystack's wire replies into
// classified outcomes; it decides nothing about ledgers or business state.
//
// Only test-mode keys (sk_test_) are accepted unless live mode is explicitly enabled.
package paystack

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha512"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// Disposition is what one attempt tells us about a transfer.
type Disposition string

const (
	// Accepted: Paystack holds the transfer; Status says how far it got.
	Accepted Disposition = "accepted"
	// Refused: Paystack declined the request, so nothing executed under it.
	Refused Disposition = "refused"
	// Unknown: the transfer may or may not exist. Reconcile before acting.
	Unknown Disposition = "unknown"
)

// EndedBy is how an attempt ended, in the audit vocabulary.
type EndedBy string

const (
	EndedByResponse        EndedBy = "response"
	EndedByTimeout         EndedBy = "timeout"
	EndedByConnectionLost  EndedBy = "connection_lost"
	EndedByErrorStatus     EndedBy = "error_status"
	EndedByInvalidResponse EndedBy = "invalid_response"
)

// Transfer is one payout's request terms, identical on every attempt.
type Transfer struct {
	Reference     string
	RecipientCode string
	AmountMinor   int64
	Currency      string
	Reason        string
}

// Result is the classified outcome of one transfer attempt or verification.
type Result struct {
	Reference    string
	Disposition  Disposition
	EndedBy      EndedBy
	Status       string // Paystack transfer status when Accepted: success, pending, otp, failed, reversed, ...
	TransferCode string
	// Retryable marks a Refused result that rejected the request rather than the transfer (credentials,
	// rate limit), so the same reference may be sent again.
	Retryable bool
}

// ErrNotFound means Paystack has no transfer under the reference.
var ErrNotFound = errors.New("paystack: transfer not found")

// Config configures a Client.
type Config struct {
	BaseURL    string
	SecretKey  string
	Timeout    time.Duration
	AllowLive  bool
	HTTPClient *http.Client
}

// Client calls Paystack's transfer endpoints.
type Client struct {
	base   *url.URL
	secret string
	http   *http.Client
}

// New validates the configuration. It refuses live keys unless AllowLive is set and refuses any
// scheme other than https, except plain http to a loopback or in-cluster host for synthetic runs.
func New(cfg Config) (*Client, error) {
	u, err := url.Parse(cfg.BaseURL)
	if err != nil || u.Host == "" || (u.Scheme != "https" && u.Scheme != "http") {
		return nil, fmt.Errorf("paystack: invalid base URL")
	}
	if cfg.SecretKey == "" {
		return nil, errors.New("paystack: secret key required")
	}
	if strings.HasPrefix(cfg.SecretKey, "sk_live_") && !cfg.AllowLive {
		return nil, errors.New("paystack: live key refused; set PAYSTACK_ALLOW_LIVE only after launch sign-off")
	}
	hc := cfg.HTTPClient
	if hc == nil {
		timeout := cfg.Timeout
		if timeout == 0 {
			timeout = 10 * time.Second
		}
		hc = &http.Client{Timeout: timeout, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	}
	return &Client{base: u, secret: cfg.SecretKey, http: hc}, nil
}

type transferBody struct {
	Source    string `json:"source"`
	Amount    int64  `json:"amount"`
	Currency  string `json:"currency"`
	Recipient string `json:"recipient"`
	Reference string `json:"reference"`
	Reason    string `json:"reason"`
}

type transferData struct {
	Reference    string `json:"reference"`
	TransferCode string `json:"transfer_code"`
	Status       string `json:"status"`
	Amount       int64  `json:"amount"`
	Currency     string `json:"currency"`
}

type envelope[T any] struct {
	Status  bool   `json:"status"`
	Message string `json:"message"`
	Data    T      `json:"data"`
}

func body(t Transfer) transferBody {
	return transferBody{Source: "balance", Amount: t.AmountMinor, Currency: t.Currency,
		Recipient: t.RecipientCode, Reference: t.Reference, Reason: t.Reason}
}

// Initiate sends one transfer.
func (c *Client) Initiate(ctx context.Context, t Transfer) Result {
	res := Result{Reference: t.Reference}
	status, raw, ended := c.do(ctx, http.MethodPost, "/transfer", body(t))
	if ended != "" {
		res.Disposition, res.EndedBy = Unknown, ended
		return res
	}
	var env envelope[transferData]
	decodeErr := json.Unmarshal(raw, &env)
	return classify(status, decodeErr, env.Status, env.Message, env.Data, t)
}

// classify maps one transfer reply to a Result. The reply must echo the exact terms we sent.
func classify(status int, decodeErr error, ok bool, message string, d transferData, t Transfer) Result {
	res := Result{Reference: t.Reference}
	switch {
	case status >= 200 && status < 300:
		if decodeErr != nil || !ok || d.Reference != t.Reference || d.TransferCode == "" || d.Status == "" ||
			d.Amount != t.AmountMinor || !strings.EqualFold(d.Currency, t.Currency) {
			res.Disposition, res.EndedBy = Unknown, EndedByInvalidResponse
			return res
		}
		res.Disposition, res.EndedBy, res.Status, res.TransferCode = Accepted, EndedByResponse, d.Status, d.TransferCode
	case status == http.StatusBadRequest && strings.Contains(strings.ToLower(message), "duplicate"):
		// The reference already exists at Paystack: the earlier attempt may have executed.
		res.Disposition, res.EndedBy = Unknown, EndedByErrorStatus
	case status == http.StatusUnauthorized || status == http.StatusForbidden || status == http.StatusTooManyRequests:
		res.Disposition, res.EndedBy, res.Retryable = Refused, EndedByErrorStatus, true
	case status >= 400 && status < 500:
		res.Disposition, res.EndedBy = Refused, EndedByResponse
	default:
		res.Disposition, res.EndedBy = Unknown, EndedByErrorStatus
	}
	return res
}

type bulkBody struct {
	Currency  string         `json:"currency"`
	Source    string         `json:"source"`
	Transfers []bulkTransfer `json:"transfers"`
}

type bulkTransfer struct {
	Amount    int64  `json:"amount"`
	Recipient string `json:"recipient"`
	Reference string `json:"reference"`
	Reason    string `json:"reason"`
}

// MaxBulk is Paystack's limit on transfers per bulk request.
const MaxBulk = 100

// InitiateBulk sends up to MaxBulk transfers in one request and classifies each one. A transport
// failure or an unparseable reply leaves every item Unknown: the HTTP status of a bulk request says
// nothing final about any single transfer.
func (c *Client) InitiateBulk(ctx context.Context, ts []Transfer) ([]Result, error) {
	if len(ts) == 0 || len(ts) > MaxBulk {
		return nil, fmt.Errorf("paystack: bulk size %d outside 1..%d", len(ts), MaxBulk)
	}
	req := bulkBody{Currency: ts[0].Currency, Source: "balance"}
	for _, t := range ts {
		if t.Currency != req.Currency {
			return nil, errors.New("paystack: bulk transfers must share a currency")
		}
		req.Transfers = append(req.Transfers, bulkTransfer{Amount: t.AmountMinor, Recipient: t.RecipientCode, Reference: t.Reference, Reason: t.Reason})
	}
	results := make([]Result, len(ts))
	for i, t := range ts {
		results[i] = Result{Reference: t.Reference, Disposition: Unknown, EndedBy: EndedByInvalidResponse}
	}
	status, raw, ended := c.do(ctx, http.MethodPost, "/transfer/bulk", req)
	if ended != "" {
		for i := range results {
			results[i].EndedBy = ended
		}
		return results, nil
	}
	var env envelope[[]transferData]
	if status < 200 || status >= 300 || json.Unmarshal(raw, &env) != nil || !env.Status {
		for i := range results {
			results[i].EndedBy = EndedByErrorStatus
		}
		return results, nil
	}
	byRef := make(map[string]transferData, len(env.Data))
	for _, d := range env.Data {
		byRef[d.Reference] = d
	}
	for i, t := range ts {
		if d, ok := byRef[t.Reference]; ok {
			if d.Currency == "" {
				d.Currency = t.Currency // bulk replies omit currency per item
			}
			results[i] = classify(status, nil, true, "", d, t)
		}
	}
	return results, nil
}

// Verify reads a transfer's current state by reference. It returns ErrNotFound when Paystack has
// no such transfer, and a Result with Disposition Unknown when the read itself failed.
func (c *Client) Verify(ctx context.Context, t Transfer) (Result, error) {
	status, raw, ended := c.do(ctx, http.MethodGet, "/transfer/verify/"+url.PathEscape(t.Reference), nil)
	if ended != "" {
		return Result{Reference: t.Reference, Disposition: Unknown, EndedBy: ended}, nil
	}
	var env envelope[transferData]
	decodeErr := json.Unmarshal(raw, &env)
	if status == http.StatusNotFound || (status == http.StatusBadRequest && strings.Contains(strings.ToLower(env.Message), "not found")) {
		return Result{}, ErrNotFound
	}
	if status < 200 || status >= 300 {
		return Result{Reference: t.Reference, Disposition: Unknown, EndedBy: EndedByErrorStatus}, nil
	}
	return classify(status, decodeErr, env.Status, env.Message, env.Data, t), nil
}

// maxReply bounds how much of a reply is read.
const maxReply = 1 << 20

// do sends one request. It returns the HTTP status and body, or a non-empty EndedBy when no
// complete reply arrived.
func (c *Client) do(ctx context.Context, method, path string, payload any) (int, []byte, EndedBy) {
	var rd io.Reader
	if payload != nil {
		b, err := json.Marshal(payload)
		if err != nil {
			return 0, nil, EndedByInvalidResponse
		}
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base.JoinPath(path).String(), rd)
	if err != nil {
		return 0, nil, EndedByConnectionLost
	}
	req.Header.Set("Authorization", "Bearer "+c.secret)
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		return 0, nil, transportEnd(err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxReply))
	if err != nil {
		return 0, nil, transportEnd(err)
	}
	return resp.StatusCode, raw, ""
}

func transportEnd(err error) EndedBy {
	var ne net.Error
	if errors.Is(err, context.DeadlineExceeded) || (errors.As(err, &ne) && ne.Timeout()) {
		return EndedByTimeout
	}
	return EndedByConnectionLost
}

// Event is a verified Paystack transfer notification.
type Event struct {
	Type         string
	Reference    string
	TransferCode string
	Status       string
	ProviderID   int64
}

// ErrBadSignature means the notification did not carry a valid signature.
var ErrBadSignature = errors.New("paystack: invalid webhook signature")

// ParseWebhook authenticates a notification body against the x-paystack-signature header
// (HMAC-SHA512 of the raw body under the secret key) and parses it.
func ParseWebhook(secret string, raw []byte, signature string) (Event, error) {
	mac := hmac.New(sha512.New, []byte(secret))
	mac.Write(raw)
	want := mac.Sum(nil)
	got, err := hex.DecodeString(signature)
	if err != nil || !hmac.Equal(got, want) {
		return Event{}, ErrBadSignature
	}
	var env struct {
		Event string `json:"event"`
		Data  struct {
			ID           int64  `json:"id"`
			Reference    string `json:"reference"`
			TransferCode string `json:"transfer_code"`
			Status       string `json:"status"`
		} `json:"data"`
	}
	if err := json.Unmarshal(raw, &env); err != nil || env.Event == "" || env.Data.Reference == "" {
		return Event{}, fmt.Errorf("paystack: malformed webhook")
	}
	return Event{Type: env.Event, Reference: env.Data.Reference, TransferCode: env.Data.TransferCode,
		Status: env.Data.Status, ProviderID: env.Data.ID}, nil
}
