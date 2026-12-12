package httpapi

import "testing"

func TestRupees(t *testing.T) {
	for in, want := range map[int64]string{
		0: "₹0.00", 5: "₹0.05", 100: "₹1.00", 123456: "₹1,234.56", 100000000: "₹1,000,000.00", -250: "-₹2.50",
	} {
		if got := Rupees(in); got != want {
			t.Errorf("Rupees(%d) = %q, want %q", in, got, want)
		}
	}
}
