package fees

import (
	"testing"

	"pgregory.net/rapid"
)

func TestComputeKnownValues(t *testing.T) {
	cases := []struct{ amount, fee int64 }{
		{100, 33},      // 2.9 -> 3, + 30
		{10_000, 320},  // Rs 100: 290 + 30
		{500, 45},      // 14.5 rounds half-up to 15, + 30
		{1_500, 74},    // 43.5 -> 44, + 30
		{99_999, 2930}, // 2899.971 -> 2900, + 30
		{1_000_000_000, 29_000_030},
	}
	for _, c := range cases {
		if got := Compute(c.amount); got != c.fee {
			t.Errorf("Compute(%d) = %d, want %d", c.amount, got, c.fee)
		}
	}
}

// Fee and merchant share always add back up to the amount, and the merchant always gets
// something, across the whole accepted range.
func TestPropertySharesAddUp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		amount := rapid.Int64Range(MinAmountMinor, MaxAmountMinor).Draw(t, "amount")
		fee := Compute(amount)
		if fee+MerchantShare(amount) != amount {
			t.Fatalf("fee %d + share %d != amount %d", fee, MerchantShare(amount), amount)
		}
		if MerchantShare(amount) <= 0 {
			t.Fatalf("merchant share %d for amount %d", MerchantShare(amount), amount)
		}
	})
}

// Compute matches exact rational arithmetic: round-half-up(amount * 29 / 1000) + 30.
func TestPropertyMatchesExactRounding(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		amount := rapid.Int64Range(MinAmountMinor, MaxAmountMinor).Draw(t, "amount")
		num := amount * 29 // fee*1000 exactly
		q, r := num/1000, num%1000
		want := q + FixedMinor
		if r >= 500 {
			want++
		}
		if got := Compute(amount); got != want {
			t.Fatalf("Compute(%d) = %d, exact = %d", amount, got, want)
		}
	})
}

// Fees never decrease as the amount grows.
func TestPropertyMonotonic(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		a := rapid.Int64Range(MinAmountMinor, MaxAmountMinor-1).Draw(t, "a")
		if Compute(a+1) < Compute(a) {
			t.Fatalf("Compute(%d)=%d > Compute(%d)=%d", a, Compute(a), a+1, Compute(a+1))
		}
	})
}
