// Package capture prepares payloads of watched devices for storage: only
// JSON, only up to a size, and with configured fields redacted before the
// payload leaves the tap.
package capture

import (
	"encoding/json"
	"strings"
)

// MaxBytes is the largest payload captured; larger ones are cut short.
const MaxBytes = 16 << 10

// Redacted replaces the value of each redacted field.
const Redacted = "‹redacted›"

// Prepare returns the payload as it may be stored: compact JSON with the
// fields at the given dotted paths replaced by Redacted. ok is false for
// payloads that are not JSON objects, which are not captured.
func Prepare(payload []byte, redact []string) (string, bool) {
	b, ok := redacted(payload, redact)
	if !ok {
		return "", false
	}
	if len(b) > MaxBytes {
		return string(b[:MaxBytes]) + "…", true
	}
	return string(b), true
}

// PrepareWhole is Prepare for hooks (ADR 0035): a payload larger than
// MaxBytes once redacted is not captured at all, since a cut payload cannot
// be mapped and every language would cut it differently.
func PrepareWhole(payload []byte, redact []string) (string, bool) {
	b, ok := redacted(payload, redact)
	if !ok || len(b) > MaxBytes {
		return "", false
	}
	return string(b), true
}

func redacted(payload []byte, redact []string) ([]byte, bool) {
	var doc map[string]any
	if err := json.Unmarshal(payload, &doc); err != nil || doc == nil {
		return nil, false
	}
	for _, p := range redact {
		redactPath(doc, strings.Split(p, "."))
	}
	b, err := json.Marshal(doc)
	return b, err == nil
}

func redactPath(m map[string]any, path []string) {
	v, ok := m[path[0]]
	if !ok {
		return
	}
	if len(path) == 1 {
		m[path[0]] = Redacted
		return
	}
	switch x := v.(type) {
	case map[string]any:
		redactPath(x, path[1:])
	case []any:
		for _, e := range x {
			if em, ok := e.(map[string]any); ok {
				redactPath(em, path[1:])
			}
		}
	}
}
