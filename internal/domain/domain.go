// Package domain holds pure ShiftPay business rules: pay-run state machine and manifest hashing.
package domain

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
	"strings"
)

type RunState string

const (
	RunDraft           RunState = "draft"
	RunValidated       RunState = "validated"
	RunPendingApproval RunState = "pending_approval"
	RunApproved        RunState = "approved"
	RunDispatched      RunState = "dispatched"
)

// Transition table: from -> allowed next states.
var runTransitions = map[RunState][]RunState{
	RunDraft:           {RunValidated},
	RunValidated:       {RunPendingApproval, RunValidated},
	RunPendingApproval: {RunApproved},
	RunApproved:        {RunDispatched},
}

func CanTransition(from, to RunState) bool {
	for _, s := range runTransitions[from] {
		if s == to {
			return true
		}
	}
	return false
}

// ManifestItem is the frozen, approval-relevant view of one pay-run item.
type ManifestItem struct {
	EarningRef       string
	ExternalWorkerID string
	RecipientID      string
	RecipientVersion int
	BankFingerprint  string
	AmountMinor      int64
}

// ManifestHash is a deterministic SHA-256 over the run identity and sorted items.
// Any change to amount, recipient, recipient version or bank fingerprint changes the hash.
func ManifestHash(runID, currency string, items []ManifestItem) string {
	sorted := append([]ManifestItem(nil), items...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].EarningRef < sorted[j].EarningRef })
	var b strings.Builder
	fmt.Fprintf(&b, "shiftpay-manifest-v1\n%s\n%s\n", runID, currency)
	for _, it := range sorted {
		fmt.Fprintf(&b, "%q|%q|%q|%d|%q|%d\n", it.EarningRef, it.ExternalWorkerID, it.RecipientID,
			it.RecipientVersion, it.BankFingerprint, it.AmountMinor)
	}
	sum := sha256.Sum256([]byte(b.String()))
	return "sha256:" + hex.EncodeToString(sum[:])
}

// NewID returns a prefixed random identifier (128 bits).
func NewID(prefix string) string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err)
	}
	return prefix + "_" + hex.EncodeToString(b[:])
}
