package api_test

import (
	"bytes"
	"context"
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

func TestMandateAPI(t *testing.T) {
	pool := testdb.New(t)
	l := ledger.New(pool)
	srv := httptest.NewServer((&api.Server{Ledger: l, Pool: pool,
		Log: slog.New(slog.NewTextHandler(io.Discard, nil))}).Handler())
	defer srv.Close()
	ctx := context.Background()

	call := func(method, path, token, key string, body any) (int, map[string]any) {
		t.Helper()
		var r io.Reader
		if body != nil {
			b, _ := json.Marshal(body)
			r = bytes.NewReader(b)
		}
		req, _ := http.NewRequest(method, srv.URL+path, r)
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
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
		return resp.StatusCode, out
	}

	owner, _ := l.CreateAccount(ctx, "owner", "KES")
	shop, _ := l.CreateAccount(ctx, "shop", "KES")
	other, _ := l.CreateAccount(ctx, "other", "KES")
	if _, err := l.Deposit(ctx, "seed", owner.ID, 100_000); err != nil {
		t.Fatal(err)
	}

	if code, _ := call("POST", "/v1/mandates", "", "", map[string]any{"account_id": owner.ID, "name": "x",
		"per_payment": 0, "per_day": 1, "payees": []any{}}); code != 400 {
		t.Errorf("bad mandate: %d, want 400", code)
	}
	code, out := call("POST", "/v1/mandates", "", "", map[string]any{"account_id": owner.ID, "name": "shopping",
		"per_payment": 5_000, "per_day": 10_000, "approve_over": 3_000,
		"payees": []map[string]any{{"account_id": shop.ID, "label": "shop"}}})
	if code != 201 {
		t.Fatalf("create mandate: %d %v", code, out)
	}
	agent, _ := out["agent_token"].(string)
	ownerTok, _ := out["owner_token"].(string)
	id := out["mandate"].(map[string]any)["id"].(string)
	if agent == "" || ownerTok == "" || agent == ownerTok {
		t.Fatalf("tokens: %q %q", agent, ownerTok)
	}

	if code, _ := call("GET", "/v1/agent/wallet", "", "", nil); code != 401 {
		t.Errorf("wallet without a token: %d", code)
	}
	if code, _ := call("GET", "/v1/agent/wallet", ownerTok, "", nil); code != 401 {
		t.Errorf("wallet with the owner token: %d", code)
	}
	code, w := call("GET", "/v1/agent/wallet", agent, "", nil)
	if code != 200 || w["balance"] != float64(100_000) || w["left_today"] != float64(10_000) {
		t.Errorf("wallet: %d %v", code, w)
	}

	if code, _ := call("POST", "/v1/agent/payments", agent, "", map[string]any{"to_account": shop.ID, "amount": 100}); code != 400 {
		t.Errorf("payment without Idempotency-Key: %d", code)
	}
	if code, p := call("POST", "/v1/agent/payments", agent, "p1", map[string]any{"to_account": shop.ID, "amount": 1_000}); code != 201 || p["status"] != "done" {
		t.Errorf("small payment: %d %v", code, p)
	}
	if code, _ := call("POST", "/v1/agent/payments", agent, "p1", map[string]any{"to_account": shop.ID, "amount": 1_000}); code != 200 {
		t.Errorf("replay: %d", code)
	}
	if code, _ := call("POST", "/v1/agent/payments", agent, "p1", map[string]any{"to_account": shop.ID, "amount": 2_000}); code != 409 {
		t.Errorf("key reused for another amount: %d", code)
	}
	if code, p := call("POST", "/v1/agent/payments", agent, "p2", map[string]any{"to_account": other.ID, "amount": 1_000}); code != 422 || p["status"] != "refused" {
		t.Errorf("payment to a non-payee: %d %v", code, p)
	}
	code, big := call("POST", "/v1/agent/payments", agent, "p3", map[string]any{"to_account": shop.ID, "amount": 4_000})
	if code != 202 || big["status"] != "pending" {
		t.Fatalf("big payment: %d %v", code, big)
	}
	pid := big["id"].(string)

	if code, _ := call("POST", "/v1/mandates/"+id+"/payments/"+pid+"/approve", agent, "", nil); code != 401 {
		t.Errorf("agent approving its own payment: %d, want 401", code)
	}
	if code, _ := call("GET", "/v1/mandates/"+id, agent, "", nil); code != 401 {
		t.Errorf("agent reading the owner view: %d", code)
	}
	if code, p := call("GET", "/v1/agent/payments/"+pid, agent, "", nil); code != 200 || p["status"] != "pending" {
		t.Errorf("agent checking its payment: %d %v", code, p)
	}
	if code, p := call("POST", "/v1/mandates/"+id+"/payments/"+pid+"/approve", ownerTok, "", nil); code != 200 || p["status"] != "done" {
		t.Errorf("owner approval: %d %v", code, p)
	}
	if code, _ := call("POST", "/v1/mandates/"+id+"/payments/"+pid+"/approve", ownerTok, "", nil); code != 409 {
		t.Errorf("approving twice: %d", code)
	}
	code, view := call("GET", "/v1/mandates/"+id, ownerTok, "", nil)
	if code != 200 || view["spent_today"] != float64(5_000) || len(view["payments"].([]any)) != 3 {
		t.Errorf("owner view: %d %v", code, view)
	}

	other2, _ := l.CreateAccount(ctx, "owner2", "KES")
	_, out2 := call("POST", "/v1/mandates", "", "", map[string]any{"account_id": other2.ID, "name": "x",
		"per_payment": 100, "per_day": 100, "payees": []map[string]any{{"account_id": shop.ID, "label": "shop"}}})
	if code, _ := call("GET", "/v1/mandates/"+id, out2["owner_token"].(string), "", nil); code != 401 {
		t.Errorf("another mandate's owner token: %d", code)
	}

	if code, _ := call("POST", "/v1/mandates/"+id+"/revoke", ownerTok, "", nil); code != 204 {
		t.Errorf("revoke: %d", code)
	}
	if code, _ := call("POST", "/v1/agent/payments", agent, "p4", map[string]any{"to_account": shop.ID, "amount": 100}); code != 403 {
		t.Errorf("payment after revoke: %d", code)
	}
	if code, w := call("GET", "/v1/agent/wallet", agent, "", nil); code != 200 || w["revoked"] != true {
		t.Errorf("wallet after revoke: %d %v", code, w)
	}
}
