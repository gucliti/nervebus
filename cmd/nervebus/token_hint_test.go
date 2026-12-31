package main

import (
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/gucliti/nervebus/internal/client"
)

func TestMissingTokenHint(t *testing.T) {
	unauth := fmt.Errorf("whoami: %w", &client.AuthError{Status: http.StatusUnauthorized, Op: "whoami"})
	forbidden := &client.AuthError{Status: http.StatusForbidden, Op: "whoami"}

	hint := missingTokenHint(unauth, []string{"-team", "a"}, "")
	for _, want := range []string{"hint:", "MSGBUS_TOKEN", "-token-file", "nervebus health"} {
		if !strings.Contains(hint, want) {
			t.Fatalf("hint %q lacks %q", hint, want)
		}
	}
	if strings.Count(hint, "\n") != 0 {
		t.Fatalf("hint must be one line: %q", hint)
	}

	silent := []struct {
		name string
		err  error
		args []string
		env  string
	}{
		{"token in env", unauth, nil, "tok-secret-value"},
		{"-token flag", unauth, []string{"-token", "tok-secret-value"}, ""},
		{"-token=value", unauth, []string{"--token=tok-secret-value"}, ""},
		{"-token-file flag", unauth, []string{"-token-file", "/tmp/t"}, ""},
		{"403", forbidden, nil, ""},
		{"other error", errors.New("boom"), nil, ""},
	}
	for _, c := range silent {
		if got := missingTokenHint(c.err, c.args, c.env); got != "" {
			t.Errorf("%s: unexpected hint %q", c.name, got)
		}
	}
	if strings.Contains(hint, "tok-secret-value") {
		t.Fatal("hint must never contain a token")
	}
}
