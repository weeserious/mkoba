package api_test

import (
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/weeserious/mkoba/internal/api"
	"github.com/weeserious/mkoba/internal/ledger"
	"github.com/weeserious/mkoba/internal/testdb"
)

func TestAPI(t *testing.T) {
	pool := testdb.New(t)
	srv := httptest.NewServer((&api.Server{Ledger: ledger.New(pool), Pool: pool,
		Log: slog.New(slog.NewTextHandler(io.Discard, nil)), MaxDeposit: 1_000_000}).Handler())
	defer srv.Close()

	call := func(method, path, key string, body any) (*http.Response, map[string]any) {
		t.Helper()
		var r io.Reader
		if body != nil {
			b, _ := json.Marshal(body)
			r = bytes.NewReader(b)
		}
		req, _ := http.NewRequest(method, srv.URL+path, r)
		if key != "" {
			req.Header.Set("Idempotency-Key", key)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		out := map[string]any{}
		json.NewDecoder(resp.Body).Decode(&out)
		return resp, out
	}

	resp, alice := call("POST", "/v1/accounts", "", map[string]any{"owner": "alice"})
	if resp.StatusCode != 201 || alice["currency"] != "KES" {
		t.Fatalf("create: %d %v", resp.StatusCode, alice)
	}
	_, bob := call("POST", "/v1/accounts", "", map[string]any{"owner": "bob", "currency": "KES"})

	if resp, _ := call("POST", "/v1/deposits", "", map[string]any{"account_id": alice["id"], "amount": 5000}); resp.StatusCode != 400 {
		t.Errorf("deposit without Idempotency-Key: %d, want 400", resp.StatusCode)
	}
	if resp, _ := call("POST", "/v1/deposits", "big", map[string]any{"account_id": alice["id"], "amount": 1_000_001}); resp.StatusCode != 422 {
		t.Errorf("deposit over the cap: %d, want 422", resp.StatusCode)
	}
	if resp, err := http.Get(srv.URL + "/"); err != nil || resp.StatusCode != 200 ||
		resp.Header.Get("Content-Type") != "text/html; charset=utf-8" {
		t.Errorf("demo page: %v %v", resp, err)
	}
	if resp, _ := call("POST", "/v1/deposits", "d1", map[string]any{"account_id": alice["id"], "amount": 5000}); resp.StatusCode != 201 {
		t.Fatalf("deposit: %d", resp.StatusCode)
	}

	transfer := map[string]any{"from_account": alice["id"], "to_account": bob["id"], "amount": 1200}
	if resp, _ := call("POST", "/v1/transfers", "t1", transfer); resp.StatusCode != 201 {
		t.Fatalf("transfer: %d", resp.StatusCode)
	}
	resp, out := call("POST", "/v1/transfers", "t1", transfer)
	if resp.StatusCode != 200 || resp.Header.Get("Idempotent-Replayed") != "true" || out["replayed"] != true {
		t.Fatalf("retry: %d %v", resp.StatusCode, out)
	}
	transfer["amount"] = 1
	if resp, _ := call("POST", "/v1/transfers", "t1", transfer); resp.StatusCode != 409 {
		t.Errorf("reused key with a different body: %d, want 409", resp.StatusCode)
	}
	transfer["amount"] = 999_999
	resp, out = call("POST", "/v1/transfers", "t2", transfer)
	if resp.StatusCode != 422 || resp.Header.Get("Content-Type") != "application/problem+json" {
		t.Errorf("overdraw: %d %s", resp.StatusCode, resp.Header.Get("Content-Type"))
	}
	if resp, _ := call("POST", "/v1/transfers", "t3", map[string]any{"from_account": alice["id"], "amount": 1, "sneaky": true}); resp.StatusCode != 400 {
		t.Errorf("unknown field: %d, want 400", resp.StatusCode)
	}

	_, acc := call("GET", "/v1/accounts/"+alice["id"].(string), "", nil)
	if acc["balance"] != float64(3800) {
		t.Fatalf("alice balance = %v, want 3800", acc["balance"])
	}
	if resp, _ := call("GET", "/v1/accounts/not-a-uuid", "", nil); resp.StatusCode != 404 {
		t.Errorf("bad id: %d, want 404", resp.StatusCode)
	}
	_, audit := call("GET", "/v1/audit", "", nil)
	if audit["total_balance"] != float64(0) || audit["mismatched_accounts"] != float64(0) {
		t.Fatalf("audit: %v", audit)
	}
}
