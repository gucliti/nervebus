package client

import "testing"

func TestErrorText(t *testing.T) {
	for name, tc := range map[string]struct{ in, want string }{
		"escaped angle brackets": {`{"error":"hop limit exceeded (hop 4 \u003e= max_hops 4)"}`, "hop limit exceeded (hop 4 >= max_hops 4)"},
		"padded":                 {"  {\"error\":\"nope\"}\n", "nope"},
		"extra field":            {`{"error":"nope","code":7}`, `{"error":"nope","code":7}`},
		"error not a string":     {`{"error":{"a":1}}`, `{"error":{"a":1}}`},
		"other key":              {`{"message":"nope"}`, `{"message":"nope"}`},
		"plain text":             {"boom\n", "boom"},
		"empty":                  {"", ""},
	} {
		if got := errorText([]byte(tc.in)); got != tc.want {
			t.Errorf("%s: got %q, want %q", name, got, tc.want)
		}
	}
}
