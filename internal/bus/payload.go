package bus

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"unicode/utf8"
)

// MaxPayloadDepth bounds JSON nesting of Envelope.Payload so decoders, the Board
// renderer and re-marshaling never face attacker-chosen recursion depth.
const MaxPayloadDepth = 32

// ValidatePayload checks that raw is valid UTF-8 JSON nested at most MaxPayloadDepth deep
// and free of numbers that decode to a non-finite float. An empty payload is valid.
// The depth scan is iterative and allocation-free.
func ValidatePayload(raw json.RawMessage) error {
	if len(raw) == 0 {
		return nil
	}
	if !utf8.Valid(raw) {
		return errors.New("payload is not valid UTF-8")
	}
	if err := checkPayloadDepth(raw); err != nil {
		return err
	}
	if !json.Valid(raw) {
		return errors.New("payload is not valid JSON")
	}
	return checkPayloadFinite(raw)
}

// checkPayloadFinite rejects numbers that overflow to +/-Inf when a decoder reads them
// into a float64. JSON allows literals like 1e999, but every JS consumer parses them as
// Infinity and re-serialises them as null, silently corrupting the payload. Only
// JSON numbers outside string literals are considered; "1e999" as a string is fine.
func checkPayloadFinite(raw []byte) error {
	inString, escaped := false, false
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		switch {
		case escaped:
			escaped = false
		case inString:
			switch c {
			case '\\':
				escaped = true
			case '"':
				inString = false
			}
		case c == '"':
			inString = true
		case c == '-' || (c >= '0' && c <= '9'):
			end := scanJSONNumber(raw, i)
			if !jsonNumberFinite(raw[i:end]) {
				return fmt.Errorf("payload number %s is not finite", truncateForError(raw[i:end]))
			}
			i = end - 1
		}
	}
	return nil
}

// scanJSONNumber returns the exclusive end offset of the JSON number starting at i.
// The caller guarantees raw[i] is '-' or a digit.
func scanJSONNumber(raw []byte, i int) int {
	j := i
	if raw[j] == '-' {
		j++
	}
	for j < len(raw) && raw[j] >= '0' && raw[j] <= '9' {
		j++
	}
	if j < len(raw) && raw[j] == '.' {
		j++
		for j < len(raw) && raw[j] >= '0' && raw[j] <= '9' {
			j++
		}
	}
	if j < len(raw) && (raw[j] == 'e' || raw[j] == 'E') {
		j++
		if j < len(raw) && (raw[j] == '+' || raw[j] == '-') {
			j++
		}
		for j < len(raw) && raw[j] >= '0' && raw[j] <= '9' {
			j++
		}
	}
	return j
}

// jsonNumberFinite reports whether literal parses to a finite float64.
func jsonNumberFinite(literal []byte) bool {
	f, err := strconv.ParseFloat(string(literal), 64)
	if err != nil {
		// Range errors (1e999) report ErrRange and still return +/-Inf.
		return false
	}
	return !math.IsInf(f, 0) && !math.IsNaN(f)
}

func truncateForError(b []byte) string {
	const max = 32
	if len(b) <= max {
		return string(b)
	}
	return string(b[:max]) + "..."
}

// checkPayloadDepth counts '{' and '[' nesting outside string literals.
func checkPayloadDepth(raw []byte) error {
	depth := 0
	inString, escaped := false, false
	for _, c := range raw {
		switch {
		case escaped:
			escaped = false
		case inString:
			switch c {
			case '\\':
				escaped = true
			case '"':
				inString = false
			}
		case c == '"':
			inString = true
		case c == '{' || c == '[':
			depth++
			if depth > MaxPayloadDepth {
				return fmt.Errorf("payload nesting exceeds %d levels", MaxPayloadDepth)
			}
		case c == '}' || c == ']':
			depth--
		}
	}
	return nil
}

// SanitizePayloadForEgress returns raw unchanged when it satisfies ValidatePayload.
// Otherwise it returns a small marker object and true. It never mutates stored data.
func SanitizePayloadForEgress(raw json.RawMessage) (json.RawMessage, bool) {
	if len(raw) == 0 || ValidatePayload(raw) == nil {
		return raw, false
	}
	return json.RawMessage(fmt.Sprintf(`{"_truncated":true,"reason":"invalid_or_deep_payload","bytes":%d}`, len(raw))), true
}
