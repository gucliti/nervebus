package bus

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func nested(n int) json.RawMessage {
	return json.RawMessage(strings.Repeat("[", n) + strings.Repeat("]", n))
}

func TestValidatePayload(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		raw  string
		ok   bool
	}{
		{"empty", "", true},
		{"scalar", `"x"`, true},
		{"depth at limit", string(nested(MaxPayloadDepth)), true},
		{"depth over limit", string(nested(MaxPayloadDepth + 1)), false},
		{"braces in string", `{"a":"` + strings.Repeat("{[", 100) + `"}`, true},
		{"escaped quote keeps string open", `{"a":"\"` + strings.Repeat("[", 100) + `"}`, true},
		{"escaped backslash then quote closes", `{"a":"\\"}`, true},
		{"deep after backslash string", `["\\",` + strings.Repeat("[", 40) + strings.Repeat("]", 40) + `]`, false},
		{"invalid utf8", "\"\xff\"", false},
		{"invalid json", `{"a":`, false},
	}
	for _, c := range cases {
		if err := ValidatePayload(json.RawMessage(c.raw)); (err == nil) != c.ok {
			t.Fatalf("%s: err=%v want ok=%v", c.name, err, c.ok)
		}
	}
}

func TestSanitizePayloadForEgress(t *testing.T) {
	t.Parallel()
	good := json.RawMessage(`{"a":1}`)
	if out, changed := SanitizePayloadForEgress(good); changed || string(out) != string(good) {
		t.Fatalf("valid payload must pass through, got %s %v", out, changed)
	}
	if out, changed := SanitizePayloadForEgress(nil); changed || out != nil {
		t.Fatalf("empty payload must pass through")
	}
	deep := nested(9999)
	out, changed := SanitizePayloadForEgress(deep)
	if !changed || !json.Valid(out) || len(out) > 100 {
		t.Fatalf("expected small valid marker, got %s %v", out, changed)
	}
	var m map[string]any
	if err := json.Unmarshal(out, &m); err != nil || m["_truncated"] != true || m["bytes"] != float64(len(deep)) {
		t.Fatalf("unexpected marker %s", out)
	}
}

func TestValidateDeepPayload(t *testing.T) {
	t.Parallel()
	env := Envelope{ID: "evt_1", Team: "a", WS: "w", From: "f", Kind: KindRequest, ToTeam: "b", Payload: nested(MaxPayloadDepth + 1), Delivery: DeliveryQueue}
	env.FillDefaults(time.Now())
	if err := env.Validate(); err == nil || !strings.Contains(err.Error(), "nesting") {
		t.Fatalf("expected nesting error, got %v", err)
	}
}

// TestValidatePayloadFinite covers the E3 debt: JSON numbers that decode to a
// non-finite float are rejected so JS consumers cannot silently turn them into null.
func TestValidatePayloadFinite(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		payload string
		wantErr bool
	}{
		{"positive overflow", `{"x":1e999}`, true},
		{"negative overflow", `{"x":-1e999}`, true},
		{"overflow in array", `[1,1e999,3]`, true},
		{"overflow nested", `{"a":{"b":[{"c":1e400}]}}`, true},
		{"huge but finite", `{"x":1e30}`, false},
		{"normal float", `{"x":1.5}`, false},
		{"negative finite", `{"x":-2.25e10}`, false},
		{"integer", `{"x":42}`, false},
		{"string looks non-finite", `{"x":"1e999"}`, false},
		{"escaped quote then number", `{"s":"a\"b","x":1}`, false},
		{"exponent no sign", `{"x":1E999}`, true},
		{"plain zero", `{"x":0}`, false},
	}
	for _, tc := range cases {
		err := ValidatePayload([]byte(tc.payload))
		if (err != nil) != tc.wantErr {
			t.Errorf("%s: ValidatePayload(%s) err=%v, wantErr=%v", tc.name, tc.payload, err, tc.wantErr)
		}
	}
}
