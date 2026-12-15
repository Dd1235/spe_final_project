package main

import (
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func testConsole() *console {
	return newConsole(config{Context: "none", Namespace: "tally", APIPort: "1"}, slog.New(slog.NewTextHandler(io.Discard, nil)))
}

func TestLocalOnlyRefusesOtherHostsAndOrigins(t *testing.T) {
	h := localOnly(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) }))
	cases := []struct {
		host, origin string
		want         int
	}{
		{"127.0.0.1:8099", "", http.StatusNoContent},
		{"localhost:8099", "http://localhost:8099", http.StatusNoContent},
		{"evil.example", "", http.StatusForbidden},                      // DNS rebinding
		{"127.0.0.1:8099", "http://evil.example", http.StatusForbidden}, // cross-site POST
	}
	for _, c := range cases {
		r := httptest.NewRequest(http.MethodPost, "http://"+c.host+"/api/kill", nil)
		r.Host = c.host
		if c.origin != "" {
			r.Header.Set("Origin", c.origin)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != c.want {
			t.Errorf("host %q origin %q: got %d, want %d", c.host, c.origin, w.Code, c.want)
		}
	}
}

// Requests that would reach kubectl, psql or the API are refused before any of them runs.
func TestInputsAreValidatedBeforeAnyCommand(t *testing.T) {
	c := testConsole()
	h := c.routes(http.NotFoundHandler())
	cases := []struct{ method, path, body string }{
		{http.MethodPost, "/api/kill", `{"pod":"vault-0"}`},
		{http.MethodPost, "/api/kill", `{"pod":"payments-api; rm -rf /"}`},
		{http.MethodGet, "/api/ledger?id=1'%20OR%201=1", ""},
		{http.MethodPost, "/api/charge", `{"key":"bad key with spaces","customer_id":"c","merchant_id":"m","amount_minor":1,"capture":true}`},
		{http.MethodPost, "/api/settle", `{"id":"not-a-uuid","action":"capture","key":"k"}`},
		{http.MethodPost, "/api/settle", `{"id":"6f1c2b9e-1111-4222-8333-444455556666","action":"refund","key":"k"}`},
		{http.MethodPost, "/api/admission", `{"case":"anything"}`},
		{http.MethodPost, "/api/load", `{"rate":100000,"minutes":5}`},
	}
	for _, tc := range cases {
		r := httptest.NewRequest(tc.method, "http://127.0.0.1:8099"+tc.path, strings.NewReader(tc.body))
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != http.StatusBadRequest {
			t.Errorf("%s %s %s: got %d, want 400 (%s)", tc.method, tc.path, tc.body, w.Code, w.Body.String())
		}
	}
}

func TestFirstLines(t *testing.T) {
	if got := firstLines("a\nb\nc\n", 2); got != "a\nb" {
		t.Fatalf("got %q", got)
	}
}
