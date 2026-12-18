package auth_test

import (
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"

	"github.com/mandateops/shiftpay-go/internal/auth"
)

var secret = []byte("0123456789abcdef0123456789abcdef")

func TestJWT(t *testing.T) {
	p := auth.Principal{Subject: "u1", Tenant: "t1", Roles: []auth.Role{auth.FinanceMaker}}
	tok, _ := auth.Sign(secret, p, time.Minute)
	got, err := auth.JWT{Secret: secret}.Authenticate(tok)
	if err != nil || got.Subject != "u1" || got.Tenant != "t1" || !got.Has(auth.FinanceMaker) {
		t.Fatalf("%+v %v", got, err)
	}
	expired, _ := auth.Sign(secret, p, -time.Minute)
	other, _ := auth.Sign([]byte("another-secret-another-secret-xx"), p, time.Minute)
	none := jwt.NewWithClaims(jwt.SigningMethodNone, jwt.MapClaims{"sub": "u1", "tenant": "t1", "iss": auth.Issuer, "aud": auth.Audience,
		"exp": time.Now().Add(time.Hour).Unix()})
	unsigned, _ := none.SignedString(jwt.UnsafeAllowNoneSignatureType)
	wrongAud := jwt.NewWithClaims(jwt.SigningMethodHS256, auth.Claims{Tenant: "t1", RegisteredClaims: jwt.RegisteredClaims{Subject: "u1",
		Issuer: auth.Issuer, Audience: jwt.ClaimStrings{"elsewhere"}, ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Hour))}})
	aud, _ := wrongAud.SignedString(secret)
	noTenant, _ := auth.Sign(secret, auth.Principal{Subject: "u1"}, time.Minute)
	for name, tok := range map[string]string{"expired": expired, "other key": other, "alg none": unsigned, "audience": aud, "no tenant": noTenant, "garbage": "x.y.z"} {
		if _, err := (auth.JWT{Secret: secret}).Authenticate(tok); err == nil {
			t.Fatalf("%s token accepted", name)
		}
	}
}

func TestStatic(t *testing.T) {
	s := auth.Static{{Token: "token-a-0123456789abcdefgh", Principal: auth.Principal{Subject: "a", Tenant: "t"}}}
	if p, err := s.Authenticate("token-a-0123456789abcdefgh"); err != nil || p.Subject != "a" {
		t.Fatalf("%+v %v", p, err)
	}
	for _, tok := range []string{"", "token-a", "token-a-0123456789abcdefgh "} {
		if _, err := s.Authenticate(tok); err == nil {
			t.Fatalf("%q accepted", tok)
		}
	}
	if _, err := (auth.Static{{Token: "", Principal: auth.Principal{Subject: "x"}}}).Authenticate(""); err == nil {
		t.Fatal("empty token matched an empty credential")
	}
}
