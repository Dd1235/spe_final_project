// Package ledger builds double-entry postings. Debits are negative, credits positive, and every
// journal entry sums to zero.
package ledger

const (
	CustomerPrefix = "customer:"
	MerchantPrefix = "merchant:"
	FeesAccount    = "platform:fees"
	// ClearingAccount holds authorized money until it is captured or released. Every hold that
	// reaches a final state must leave it at zero for that payment (invariant I8).
	ClearingAccount = "clearing:holds"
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

// AuthorizePostings moves an authorized amount from the customer into the clearing account.
func AuthorizePostings(customer string, amount int64) []Posting {
	return []Posting{
		{Account: CustomerPrefix + customer, Amount: -amount},
		{Account: ClearingAccount, Amount: amount},
	}
}

// CapturePostings settles a hold of authorized: captured goes to the merchant less the fee (on the
// captured amount), and whatever was not captured goes back to the customer, all in one entry.
func CapturePostings(customer, merchant string, authorized, captured, fee int64) []Posting {
	ps := []Posting{
		{Account: ClearingAccount, Amount: -authorized},
		{Account: MerchantPrefix + merchant, Amount: captured - fee},
		{Account: FeesAccount, Amount: fee},
	}
	if rest := authorized - captured; rest > 0 {
		ps = append(ps, Posting{Account: CustomerPrefix + customer, Amount: rest})
	}
	return ps
}

// ReleasePostings gives a hold back to the customer (a void or an expiry).
func ReleasePostings(customer string, amount int64) []Posting {
	return []Posting{
		{Account: ClearingAccount, Amount: -amount},
		{Account: CustomerPrefix + customer, Amount: amount},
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
