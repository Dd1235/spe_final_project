// Package fees holds the one fee formula. The payments API and the reconciler both call
// Compute, so a change here is a change to what "correct" means everywhere.
package fees

import "github.com/Dd1235/spe_final_project/internal/faults"

const (
	// RateBasisPoints is 2.9% expressed in hundredths of a percent.
	RateBasisPoints = 290
	// FixedMinor is the flat part of the fee, in paise.
	FixedMinor = 30

	// MinAmountMinor is the smallest charge accepted (Rs 1). Below it the fee would exceed the amount.
	MinAmountMinor = 100
	// MaxAmountMinor is the largest charge accepted (Rs 1 crore). It keeps every product in int64.
	MaxAmountMinor = 1_000_000_000
)

// Compute returns the fee for a charge of amount paise: 2.9% rounded half-up, plus 30 paise.
// Integer arithmetic only; money never touches a float.
func Compute(amount int64) int64 {
	if faults.On("fee_truncate") {
		return amount*RateBasisPoints/10000 + FixedMinor
	}
	return (amount*RateBasisPoints+5000)/10000 + FixedMinor
}

// MerchantShare is what the merchant is credited for a charge of amount paise.
func MerchantShare(amount int64) int64 {
	return amount - Compute(amount)
}
