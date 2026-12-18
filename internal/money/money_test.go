package money

import (
	"math/rand"
	"strconv"
	"testing"
)

func TestParseMinor(t *testing.T) {
	good := map[string]int64{"1": 1, "187500": 187500, "1000000000": MaxItemMinor}
	for s, want := range good {
		got, err := ParseMinor(s)
		if err != nil || got != want {
			t.Fatalf("ParseMinor(%q) = %d, %v", s, got, err)
		}
	}
	for _, s := range []string{"", "0", "01", "-5", "+5", "1.5", " 1", "1e3", "1000000001", "99999999999999999999"} {
		if _, err := ParseMinor(s); err == nil {
			t.Fatalf("ParseMinor(%q) should fail", s)
		}
	}
}

// Property: round-trip of any valid amount is identity.
func TestParseFormatRoundTrip(t *testing.T) {
	r := rand.New(rand.NewSource(1))
	for i := 0; i < 10000; i++ {
		v := r.Int63n(MaxItemMinor) + 1
		got, err := ParseMinor(Format(v))
		if err != nil || got != v {
			t.Fatalf("round trip %d -> %d %v", v, got, err)
		}
	}
	_ = strconv.Itoa
}

func TestAddOverflow(t *testing.T) {
	if _, err := Add(1<<62, 1<<62); err == nil {
		t.Fatal("expected overflow")
	}
}
