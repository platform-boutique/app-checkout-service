package checkout

import (
	"crypto/sha256"
	"encoding/hex"
)

// sessionFingerprint is what the logs show instead of PlaceOrderRequest.user_id (OB-13): that value is the cart key,
// for an anonymous visitor the session cookie itself, a credential for the cart and the orders. The first 8 hex
// characters of its SHA-256, the same as sessionFingerprint in the frontend, so the lines of one visitor still join.
// Spans carry no form of it.
func sessionFingerprint(id string) string {
	sum := sha256.Sum256([]byte(id))
	return hex.EncodeToString(sum[:4])
}
