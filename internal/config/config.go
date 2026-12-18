// Package config reads process configuration from the environment, once, at start-up.
package config

import (
	"fmt"
	"os"
	"strconv"
	"time"

	"github.com/mandateops/shiftpay-go/internal/auth"
)

// Env reads typed variables and collects every problem, so a bad deployment reports all of them.
type Env struct{ errs []error }

// Err returns the collected problems, or nil.
func (e *Env) Err() error {
	if len(e.errs) == 0 {
		return nil
	}
	return fmt.Errorf("configuration: %v", e.errs)
}

// Required returns a non-empty variable.
func (e *Env) Required(name string) string {
	v := os.Getenv(name)
	if v == "" {
		e.errs = append(e.errs, fmt.Errorf("%s is required", name))
	}
	return v
}

// String returns a variable or its default.
func (e *Env) String(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}

// Int returns an integer variable or its default.
func (e *Env) Int(name string, def int64) int64 {
	v := os.Getenv(name)
	if v == "" {
		return def
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		e.errs = append(e.errs, fmt.Errorf("%s: %w", name, err))
	}
	return n
}

// Duration returns a duration variable (Go syntax, e.g. "500ms") or its default.
func (e *Env) Duration(name string, def time.Duration) time.Duration {
	v := os.Getenv(name)
	if v == "" {
		return def
	}
	d, err := time.ParseDuration(v)
	if err != nil || d < 0 {
		e.errs = append(e.errs, fmt.Errorf("%s: invalid duration", name))
	}
	return d
}

// Bool reports whether a variable is exactly "true".
func (e *Env) Bool(name string) bool { return os.Getenv(name) == "true" }

// serviceRoles are the fixed principals behind service credentials. The client creates work, the
// operator checks and executes it, and the viewer only reads: maker-checker holds between them.
var serviceRoles = []struct {
	env, subject string
	roles        []auth.Role
}{
	{"SHIFTPAY_CLIENT_TOKEN", auth.ServicePrefix + "client", []auth.Role{auth.FinanceMaker, auth.FinanceViewer}},
	{"SHIFTPAY_OPERATOR_TOKEN", auth.ServicePrefix + "operator", []auth.Role{auth.FinanceApprover, auth.FinanceAdmin, auth.FinanceViewer}},
	{"SHIFTPAY_VIEWER_TOKEN", auth.ServicePrefix + "viewer", []auth.Role{auth.AuditViewer, auth.FinanceViewer}},
}

// minTokenLength rejects guessable service tokens.
const minTokenLength = 24

// ServiceCredentials reads the optional service tokens. They need SHIFTPAY_SERVICE_TENANT.
func (e *Env) ServiceCredentials() auth.Static {
	var creds auth.Static
	tenant := os.Getenv("SHIFTPAY_SERVICE_TENANT")
	for _, sr := range serviceRoles {
		token := os.Getenv(sr.env)
		if token == "" {
			continue
		}
		if tenant == "" || len(token) < minTokenLength {
			e.errs = append(e.errs, fmt.Errorf("%s needs SHIFTPAY_SERVICE_TENANT and at least %d characters", sr.env, minTokenLength))
			continue
		}
		creds = append(creds, auth.StaticCredential{Token: token, Principal: auth.Principal{Subject: sr.subject, Tenant: tenant, Roles: sr.roles}})
	}
	return creds
}
