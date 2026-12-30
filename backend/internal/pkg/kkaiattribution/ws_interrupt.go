package kkaiattribution

import (
	"crypto/sha256"
	"fmt"
)

// WSInterruptHeader opts into per-response capability negotiation. Only a
// verified NewAPI request may receive the marker on response.created.
const WSInterruptHeader = "X-NewAPI-WS-Interrupt"

func WSInterruptField(nonce string) string {
	if nonce == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(nonce))
	return fmt.Sprintf("_kkai_interrupt_%x", sum[:12])
}
