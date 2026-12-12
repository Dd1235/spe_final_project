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
