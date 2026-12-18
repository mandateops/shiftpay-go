package domain

import "testing"

func TestManifestHashDeterministicAndSensitive(t *testing.T) {
	a := []ManifestItem{
		{"shift-1", "w1", "rcp_1", 1, "fp1", 100},
		{"shift-2", "w2", "rcp_2", 1, "fp2", 200},
	}
	rev := []ManifestItem{a[1], a[0]}
	if ManifestHash("run", "ZAR", a) != ManifestHash("run", "ZAR", rev) {
		t.Fatal("hash must not depend on input order")
	}
	changed := append([]ManifestItem(nil), a...)
	changed[0].AmountMinor = 101
	if ManifestHash("run", "ZAR", a) == ManifestHash("run", "ZAR", changed) {
		t.Fatal("amount change must change hash")
	}
	changed = append([]ManifestItem(nil), a...)
	changed[1].RecipientVersion = 2
	if ManifestHash("run", "ZAR", a) == ManifestHash("run", "ZAR", changed) {
		t.Fatal("recipient version change must change hash")
	}
}

func TestTransitions(t *testing.T) {
	if !CanTransition(RunApproved, RunDispatched) || CanTransition(RunDraft, RunApproved) {
		t.Fatal("transition table wrong")
	}
}
