// Package ledger builds double-entry postings. Debits are negative, credits positive, and every
// journal entry sums to zero.
package ledger

const (
	CustomerPrefix = "customer:"
	MerchantPrefix = "merchant:"
	FeesAccount    = "platform:fees"
)

// Posting is one line of a journal entry.
type Posting struct {
	Account string
	Amount  int64 // signed minor units: debit < 0, credit > 0
}

// ChargePostings returns the three postings for a charge of amount from customer to merchant
// with the given fee: debit the customer, credit the merchant its share, credit the platform the fee.
func ChargePostings(customer, merchant string, amount, fee int64) []Posting {
	return []Posting{
		{Account: CustomerPrefix + customer, Amount: -amount},
		{Account: MerchantPrefix + merchant, Amount: amount - fee},
		{Account: FeesAccount, Amount: fee},
	}
}

// Sum adds the signed amounts of postings.
func Sum(ps []Posting) int64 {
	var s int64
	for _, p := range ps {
		s += p.Amount
	}
	return s
}

// Balanced reports whether postings form a valid journal entry.
func Balanced(ps []Posting) bool {
	return len(ps) >= 2 && Sum(ps) == 0
}
