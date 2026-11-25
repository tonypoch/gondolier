package client

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"gondolier/fondamenta/trace"
)

func TestClientDoJSONHeadersTraceAndErrors(t *testing.T) {
	var gotUser, gotAuth, gotTraceparent, gotCustom string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/health":
			w.WriteHeader(http.StatusOK)
		case "/echo":
			gotUser = r.Header.Get("X-GONDOLIER-USER")
			gotAuth = r.Header.Get("Authorization")
			gotTraceparent = r.Header.Get(trace.HeaderTraceparent)
			gotCustom = r.Header.Get("X-Custom")
			var body map[string]string
			_ = json.NewDecoder(r.Body).Decode(&body)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]string{"ok": body["msg"]})
		case "/fail":
			http.Error(w, "boom", http.StatusBadGateway)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	c := New(srv.URL)
	c.User = "alice"
	c.AuthToken = "secret-tok"

	if !c.Healthy(context.Background()) {
		t.Fatal("expected Healthy() == true")
	}

	tc := trace.NewRoot()
	ctx := trace.WithContext(context.Background(), tc)
	var out map[string]string
	err := c.DoJSONWithHeaders(ctx, http.MethodPost, "/echo", map[string]string{"msg": "hi"}, &out, map[string]string{"X-Custom": "1"})
	if err != nil {
		t.Fatalf("DoJSONWithHeaders failed: %v", err)
	}
	if out["ok"] != "hi" || gotUser != "alice" || gotAuth != "Bearer secret-tok" || gotTraceparent != tc.String() || gotCustom != "1" {
		t.Fatalf("unexpected headers/output: out=%v user=%q auth=%q tp=%q custom=%q", out, gotUser, gotAuth, gotTraceparent, gotCustom)
	}

	if err := c.DoJSON(ctx, http.MethodGet, "/fail", nil, nil); err == nil || !strings.Contains(err.Error(), "502") {
		t.Fatalf("expected 502 error, got %v", err)
	}
}
