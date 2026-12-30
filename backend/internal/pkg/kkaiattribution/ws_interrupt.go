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

// WSAttemptTag correlates one authenticated response.create across gateways.
// Count warmups but not controls. Never log the nonce or capability field.
func WSAttemptTag(interruptField string, turn int) string {
	if interruptField == "" || turn < 1 {
		return "none"
	}
	sum := sha256.Sum256([]byte(fmt.Sprintf("responses-attempt-v1:%s:%d", interruptField, turn)))
	return fmt.Sprintf("%x", sum[:8])
}
