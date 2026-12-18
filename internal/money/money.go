// Package money handles ZAR amounts as int64 minor units (cents). No floats anywhere.
package money

import (
	"errors"
	"math"
	"strconv"
)

// MaxItemMinor bounds a single payout (R10,000,000.00) to keep sums far from overflow.
const MaxItemMinor int64 = 1_000_000_000

var ErrInvalid = errors.New("amountMinor must be a canonical positive integer string")

// ParseMinor parses the API's canonical decimal string of minor units ("187500").
// Rejects signs, leading zeros, whitespace, decimals, zero and values above MaxItemMinor.
func ParseMinor(s string) (int64, error) {
	if s == "" || len(s) > 19 || s[0] == '0' {
		return 0, ErrInvalid
	}
	for _, r := range s {
		if r < '0' || r > '9' {
			return 0, ErrInvalid
		}
	}
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil || v <= 0 || v > MaxItemMinor {
		return 0, ErrInvalid
	}
	return v, nil
}

// Add returns a+b, failing on overflow.
func Add(a, b int64) (int64, error) {
	if (b > 0 && a > math.MaxInt64-b) || (b < 0 && a < math.MinInt64-b) {
		return 0, errors.New("money overflow")
	}
	return a + b, nil
}

func Format(v int64) string { return strconv.FormatInt(v, 10) }
