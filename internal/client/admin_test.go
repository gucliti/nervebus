package client

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// TestEnrollOverTLS: the code travels only in the Authorization header of an HTTPS request
// and the body is empty, so identity and scope cannot be supplied by the caller.
func TestEnrollOverTLS(t *testing.T) {
	var gotAuth, gotBody, gotPath string
	ts := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		gotAuth, gotBody, gotPath = r.Header.Get("Authorization"), string(raw), r.Method+" "+r.URL.Path
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_, _ = io.WriteString(w, `{"token":"nb_new","role":"agent","name":"n","team":"t","allowed_workspaces":["w"],"default_ws":"w"}`)
	}))
	defer ts.Close()
	c := New(ts.URL, "nb_enr_code", 5*time.Second)
	c.http.Transport = ts.Client().Transport
	res, err := c.Enroll(context.Background())
	if err != nil || res.Token != "nb_new" || res.DefaultWS != "w" {
		t.Fatalf("enroll: %+v %v", res, err)
	}
	if gotAuth != "Bearer nb_enr_code" || gotBody != "" || gotPath != "POST /api/enroll" {
		t.Fatalf("request: auth=%q body=%q %s", gotAuth, gotBody, gotPath)
	}
}
