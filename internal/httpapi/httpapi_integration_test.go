package httpapi_test

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Dd1235/spe_final_project/internal/httpapi"
	"github.com/Dd1235/spe_final_project/internal/payments"
	"github.com/Dd1235/spe_final_project/internal/testdb"
)

func server(t *testing.T) *httptest.Server {
	svc := &payments.Service{Pool: testdb.New(t), Version: "abc1234"}
	api := &httpapi.Server{Svc: svc, Log: slog.New(slog.NewTextHandler(io.Discard, nil)), Version: "abc1234", Pod: "pod-1"}
	ts := httptest.NewServer(api.Handler())
	t.Cleanup(ts.Close)
	return ts
}

func post(t *testing.T, ts *httptest.Server, key, body string) (*http.Response, map[string]any) {
	t.Helper()
	r, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/payments", strings.NewReader(body))
	if key != "" {
		r.Header.Set("Idempotency-Key", key)
	}
	resp, err := http.DefaultClient.Do(r)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var out map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return resp, out
}

func TestPaymentsAPI(t *testing.T) {
	ts := server(t)
	body := `{"customer_id":"c-1","merchant_id":"m-1","amount_minor":10000}`

	resp, p := post(t, ts, "key-1", body)
	if resp.StatusCode != http.StatusCreated || p["status"] != "succeeded" || p["fee_minor"].(float64) != 320 {
		t.Fatalf("create: %d %v", resp.StatusCode, p)
	}
	if resp.Header.Get("X-App-Version") != "abc1234" {
		t.Error("missing X-App-Version")
	}

	resp, again := post(t, ts, "key-1", body)
	if resp.StatusCode != http.StatusOK || resp.Header.Get("Idempotent-Replayed") != "true" || again["id"] != p["id"] {
		t.Fatalf("replay: %d %v", resp.StatusCode, again)
	}

	if resp, _ := post(t, ts, "key-1", `{"customer_id":"c-1","merchant_id":"m-1","amount_minor":10001}`); resp.StatusCode != http.StatusUnprocessableEntity {
		t.Fatalf("key reuse: %d", resp.StatusCode)
	}
	if resp, _ := post(t, ts, "", body); resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("missing key: %d", resp.StatusCode)
	}
	if resp, _ := post(t, ts, "key-2", `{"customer_id":"c-1","amount_minor":"x"}`); resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("bad json: %d", resp.StatusCode)
	}

	get, err := http.Get(ts.URL + "/v1/payments/" + p["id"].(string))
	if err != nil || get.StatusCode != http.StatusOK {
		t.Fatalf("get: %v %v", err, get.StatusCode)
	}
	get.Body.Close()
	if r, _ := http.Get(ts.URL + "/v1/payments/00000000-0000-0000-0000-000000000000"); r.StatusCode != http.StatusNotFound {
		t.Fatalf("missing payment: %d", r.StatusCode)
	}

	audit, err := http.Post(ts.URL+"/v1/audit/keys", "application/json", strings.NewReader(`{"keys":["key-1","nope"]}`))
	if err != nil {
		t.Fatal(err)
	}
	var counts struct {
		Counts map[string]payments.KeyCount `json:"counts"`
	}
	_ = json.NewDecoder(audit.Body).Decode(&counts)
	audit.Body.Close()
	if counts.Counts["key-1"].Total != 1 || counts.Counts["nope"].Total != 0 {
		t.Fatalf("audit: %+v", counts)
	}
}

func TestStatusPageAndProbes(t *testing.T) {
	ts := server(t)
	post(t, ts, "k", `{"customer_id":"c-9","merchant_id":"m-9","amount_minor":123456}`)
	resp, err := http.Get(ts.URL + "/")
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	page := string(b)
	for _, want := range []string{httpapi.Banner, "abc1234", "pod-1", "₹1,234.56", "c-9"} {
		if !strings.Contains(page, want) {
			t.Errorf("status page missing %q", want)
		}
	}
	for _, path := range []string{"/healthz", "/readyz"} {
		r, err := http.Get(ts.URL + path)
		if err != nil || r.StatusCode != http.StatusOK {
			t.Errorf("%s: %v %d", path, err, r.StatusCode)
		}
	}
}
