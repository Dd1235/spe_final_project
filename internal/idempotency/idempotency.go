// Package idempotency derives the keys that make retried charges safe.
package idempotency

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
)

// ScopedKey is the unique key stored in payments.idempotency_key. Client keys are scoped per
// merchant, so two merchants may reuse the same key without colliding.
func ScopedKey(merchant, clientKey string) string {
	return merchant + ":" + clientKey
}

// RequestHash fingerprints the business content of a charge. The same key with a different
// hash is a client bug and is rejected with 422.
func RequestHash(customer, merchant, currency string, amount int64) []byte {
	h := sha256.New()
	for _, s := range []string{customer, merchant, currency} {
		var n [4]byte
		binary.BigEndian.PutUint32(n[:], uint32(len(s))) // #nosec G115 -- lengths are bounded by request validation
		h.Write(n[:])
		h.Write([]byte(s))
	}
	var a [8]byte
	binary.BigEndian.PutUint64(a[:], uint64(amount)) // #nosec G115 -- amount is validated positive
	h.Write(a[:])
	return h.Sum(nil)
}

// KeyHash is a short, non-reversible form of a client key that is safe to log.
func KeyHash(clientKey string) string {
	s := sha256.Sum256([]byte(clientKey))
	return hex.EncodeToString(s[:6])
}
