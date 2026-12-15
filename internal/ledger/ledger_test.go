package ledger

import (
	"fmt"
	"testing"

	"pgregory.net/rapid"

	"github.com/Dd1235/spe_final_project/internal/fees"
)

func TestChargePostings(t *testing.T) {
	ps := ChargePostings("c1", "m1", 10_000, 320)
	want := []Posting{{"customer:c1", -10_000}, {"merchant:m1", 9_680}, {"platform:fees", 320}}
	if fmt.Sprint(ps) != fmt.Sprint(want) {
		t.Fatalf("got %v, want %v", ps, want)
	}
	if !Balanced(ps) {
		t.Fatal("charge postings do not balance")
	}
}

func TestBalancedRejectsSingleOrUneven(t *testing.T) {
	if Balanced([]Posting{{"a", 0}}) {
		t.Error("a single posting is not an entry")
	}
	if Balanced([]Posting{{"a", -5}, {"b", 4}}) {
		t.Error("uneven entry reported balanced")
	}
}

// Any random sequence of charges leaves the whole ledger at zero, the fee account equal to
// the sum of fees, and every customer debited exactly what they paid.
func TestPropertyRandomChargeSequencesBalance(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		n := rapid.IntRange(1, 200).Draw(t, "n")
		balances := map[string]int64{}
		var total, feeTotal int64
		paid := map[string]int64{}
		for i := 0; i < n; i++ {
			c := fmt.Sprintf("c%d", rapid.IntRange(0, 9).Draw(t, "customer"))
			m := fmt.Sprintf("m%d", rapid.IntRange(0, 4).Draw(t, "merchant"))
			amount := rapid.Int64Range(fees.MinAmountMinor, fees.MaxAmountMinor).Draw(t, "amount")
			fee := fees.Compute(amount)
			ps := ChargePostings(c, m, amount, fee)
			if !Balanced(ps) {
				t.Fatalf("entry %d unbalanced: %v", i, ps)
			}
			for _, p := range ps {
				balances[p.Account] += p.Amount
				total += p.Amount
			}
			feeTotal += fee
			paid[c] += amount
		}
		if total != 0 {
			t.Fatalf("ledger sums to %d", total)
		}
		if balances[FeesAccount] != feeTotal {
			t.Fatalf("fees account %d, fees charged %d", balances[FeesAccount], feeTotal)
		}
		for c, amt := range paid {
			if balances[CustomerPrefix+c] != -amt {
				t.Fatalf("customer %s balance %d, paid %d", c, balances[CustomerPrefix+c], amt)
			}
		}
	})
}

func TestCapturePostingsPartialReleasesTheRest(t *testing.T) {
	ps := CapturePostings("c1", "m1", 10_000, 6_000, 192)
	want := []Posting{{"clearing:holds", -10_000}, {"merchant:m1", 5_808}, {"platform:fees", 192}, {"customer:c1", 4_000}}
	if fmt.Sprint(ps) != fmt.Sprint(want) {
		t.Fatalf("got %v, want %v", ps, want)
	}
	if !Balanced(ps) {
		t.Fatal("capture postings do not balance")
	}
	if full := CapturePostings("c1", "m1", 10_000, 10_000, 320); len(full) != 3 || !Balanced(full) {
		t.Fatalf("full capture: %v", full)
	}
}

// Any random mix of authorizations settled by full capture, partial capture, void or expiry
// balances entry by entry, drains the clearing account to zero, and leaves each customer down by
// exactly what was captured from them.
func TestPropertyHoldsAlwaysDrainClearing(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		n := rapid.IntRange(1, 200).Draw(t, "n")
		balances := map[string]int64{}
		captured := map[string]int64{}
		post := func(ps []Posting) {
			if !Balanced(ps) {
				t.Fatalf("unbalanced entry %v", ps)
			}
			for _, p := range ps {
				balances[p.Account] += p.Amount
			}
		}
		for i := 0; i < n; i++ {
			c := fmt.Sprintf("c%d", rapid.IntRange(0, 9).Draw(t, "customer"))
			m := fmt.Sprintf("m%d", rapid.IntRange(0, 4).Draw(t, "merchant"))
			amount := rapid.Int64Range(fees.MinAmountMinor, fees.MaxAmountMinor).Draw(t, "amount")
			post(AuthorizePostings(c, amount))
			switch rapid.IntRange(0, 3).Draw(t, "outcome") {
			case 0: // full capture
				post(CapturePostings(c, m, amount, amount, fees.Compute(amount)))
				captured[c] += amount
			case 1: // partial capture
				cap := rapid.Int64Range(fees.MinAmountMinor, amount).Draw(t, "captured")
				post(CapturePostings(c, m, amount, cap, fees.Compute(cap)))
				captured[c] += cap
			default: // void or expiry
				post(ReleasePostings(c, amount))
			}
		}
		if balances[ClearingAccount] != 0 {
			t.Fatalf("clearing holds %d after every hold settled", balances[ClearingAccount])
		}
		for c, amt := range captured {
			if balances[CustomerPrefix+c] != -amt {
				t.Fatalf("customer %s balance %d, captured %d", c, balances[CustomerPrefix+c], amt)
			}
		}
	})
}
