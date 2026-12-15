package idempotency

import (
	"bytes"
	"testing"

	"pgregory.net/rapid"
)

func TestRequestHashDistinguishesFields(t *testing.T) {
	base := RequestHash("c1", "m1", "INR", 100)
	for name, h := range map[string][]byte{
		"customer": RequestHash("c2", "m1", "INR", 100),
		"merchant": RequestHash("c1", "m2", "INR", 100),
		"amount":   RequestHash("c1", "m1", "INR", 101),
		// length-prefixing stops "c1"+"m1x" colliding with "c1m"+"1x"
		"boundary": RequestHash("c1m", "1", "INR", 100),
	} {
		if bytes.Equal(base, h) {
			t.Errorf("hash ignores %s", name)
		}
	}
	if !bytes.Equal(base, RequestHash("c1", "m1", "INR", 100)) {
		t.Error("hash is not deterministic")
	}
}

func TestPropertyNoBoundaryCollisions(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		a := rapid.StringMatching(`[a-z0-9]{1,10}`).Draw(t, "a")
		b := rapid.StringMatching(`[a-z0-9]{1,10}`).Draw(t, "b")
		c := rapid.StringMatching(`[a-z0-9]{1,10}`).Draw(t, "c")
		d := rapid.StringMatching(`[a-z0-9]{1,10}`).Draw(t, "d")
		if a == c && b == d {
			return
		}
		if bytes.Equal(RequestHash(a, b, "INR", 1), RequestHash(c, d, "INR", 1)) {
			t.Fatalf("collision: (%q,%q) vs (%q,%q)", a, b, c, d)
		}
	})
}

func TestScopedKeyAndKeyHash(t *testing.T) {
	if ScopedKey("m1", "k") == ScopedKey("m2", "k") {
		t.Error("keys are not scoped per merchant")
	}
	if len(KeyHash("abc")) != 12 || KeyHash("abc") == KeyHash("abd") {
		t.Error("unexpected key hash")
	}
}

func TestAuthorizationHashDiffersFromCharge(t *testing.T) {
	if bytes.Equal(RequestHash("c1", "m1", "INR", 100), AuthorizationHash("c1", "m1", "INR", 100)) {
		t.Fatal("an authorization and a charge with the same body must not share a request hash")
	}
	if !bytes.Equal(AuthorizationHash("c1", "m1", "INR", 100), AuthorizationHash("c1", "m1", "INR", 100)) {
		t.Fatal("authorization hash is not deterministic")
	}
}
