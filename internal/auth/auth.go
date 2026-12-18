// Package auth turns a bearer credential into a Principal. Authorisation (which role may do what)
// stays with the handlers; this package only establishes identity.
package auth

import (
	"context"
	"crypto/subtle"
	"errors"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

// Role is a ShiftPay permission set.
type Role string

const (
	FinanceViewer   Role = "finance_viewer"
	FinanceMaker    Role = "finance_maker"
	FinanceApprover Role = "finance_approver"
	FinanceAdmin    Role = "finance_admin"
	ServiceWorker   Role = "service_worker"
	AuditViewer     Role = "audit_viewer"
)

// Principal is an authenticated caller scoped to one tenant.
type Principal struct {
	Subject string
	Tenant  string
	Roles   []Role
}

// Has reports whether p holds any of roles.
func (p Principal) Has(roles ...Role) bool {
	for _, have := range p.Roles {
		for _, want := range roles {
			if have == want {
				return true
			}
		}
	}
	return false
}

// ErrUnauthenticated hides why a credential failed: callers learn nothing about valid tokens.
var ErrUnauthenticated = errors.New("unauthenticated")

// Authenticator establishes a Principal from a bearer credential.
type Authenticator interface {
	Authenticate(token string) (Principal, error)
}

// Issuer and Audience bind ShiftPay JWTs to this service.
const (
	Issuer   = "shiftpay"
	Audience = "shiftpay-api"
)

// Claims is the JWT body ShiftPay accepts.
type Claims struct {
	Tenant string `json:"tenant"`
	Roles  []Role `json:"roles"`
	jwt.RegisteredClaims
}

// JWT verifies HS256 tokens. A production deployment replaces it with OIDC (RS256/ES256 with JWKS)
// behind the same Authenticator contract.
type JWT struct {
	Secret []byte
	Now    func() time.Time
}

// Authenticate implements Authenticator.
func (v JWT) Authenticate(token string) (Principal, error) {
	opts := []jwt.ParserOption{jwt.WithValidMethods([]string{"HS256"}), jwt.WithIssuer(Issuer),
		jwt.WithAudience(Audience), jwt.WithExpirationRequired()}
	if v.Now != nil {
		opts = append(opts, jwt.WithTimeFunc(v.Now))
	}
	var c Claims
	if _, err := jwt.ParseWithClaims(token, &c, func(*jwt.Token) (any, error) { return v.Secret, nil }, opts...); err != nil {
		return Principal{}, ErrUnauthenticated
	}
	if c.Subject == "" || c.Tenant == "" || strings.HasPrefix(c.Subject, ServicePrefix) {
		return Principal{}, ErrUnauthenticated
	}
	return Principal{Subject: c.Subject, Tenant: c.Tenant, Roles: c.Roles}, nil
}

// Sign issues an HS256 token. Used by tests and local tooling only.
func Sign(secret []byte, p Principal, ttl time.Duration) (string, error) {
	now := time.Now()
	c := Claims{Tenant: p.Tenant, Roles: p.Roles, RegisteredClaims: jwt.RegisteredClaims{
		Subject: p.Subject, Issuer: Issuer, Audience: jwt.ClaimStrings{Audience},
		IssuedAt: jwt.NewNumericDate(now), ExpiresAt: jwt.NewNumericDate(now.Add(ttl))}}
	return jwt.NewWithClaims(jwt.SigningMethodHS256, c).SignedString(secret)
}

// ServicePrefix marks service-account subjects. JWT subjects may not use it, so a token can never
// pose as a service account and maker-checker comparisons cannot confuse the two.
const ServicePrefix = "svc-"

// StaticCredential maps one opaque service token to a principal.
type StaticCredential struct {
	Token     string
	Principal Principal
}

// Static accepts a fixed set of service tokens, compared in constant time. It exists for service
// accounts whose credentials are issued outside ShiftPay, such as an audit host's session tokens.
type Static []StaticCredential

// Authenticate implements Authenticator.
func (s Static) Authenticate(token string) (Principal, error) {
	var found *Principal
	for i := range s {
		// Compare against every entry so timing does not reveal which one matched.
		if subtle.ConstantTimeCompare([]byte(s[i].Token), []byte(token)) == 1 && s[i].Token != "" {
			found = &s[i].Principal
		}
	}
	if found == nil {
		return Principal{}, ErrUnauthenticated
	}
	return *found, nil
}

// Chain tries each Authenticator in order.
type Chain []Authenticator

// Authenticate implements Authenticator.
func (c Chain) Authenticate(token string) (Principal, error) {
	for _, a := range c {
		if p, err := a.Authenticate(token); err == nil {
			return p, nil
		}
	}
	return Principal{}, ErrUnauthenticated
}

type ctxKey struct{}

// With stores p in ctx.
func With(ctx context.Context, p Principal) context.Context {
	return context.WithValue(ctx, ctxKey{}, p)
}

// From returns the Principal stored by With.
func From(ctx context.Context) (Principal, bool) {
	p, ok := ctx.Value(ctxKey{}).(Principal)
	return p, ok
}
