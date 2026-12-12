package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

type Wallet struct {
	Base  string
	Token string
	HTTP  *http.Client
}

type Reply struct {
	Status int
	Body   json.RawMessage
}

func (w *Wallet) do(ctx context.Context, method, path, key string, body any) (Reply, error) {
	var rd io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return Reply{}, err
		}
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(w.Base, "/")+path, rd)
	if err != nil {
		return Reply{}, err
	}
	req.Header.Set("Authorization", "Bearer "+w.Token)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	c := w.HTTP
	if c == nil {
		c = &http.Client{Timeout: 30 * time.Second}
	}
	res, err := c.Do(req)
	if err != nil {
		return Reply{}, err
	}
	defer res.Body.Close()
	b, err := io.ReadAll(io.LimitReader(res.Body, 1<<20))
	if err != nil {
		return Reply{}, err
	}
	if res.StatusCode >= 500 {
		return Reply{}, fmt.Errorf("wallet: %s %s: %s", method, path, res.Status)
	}
	if !json.Valid(b) {
		b, _ = json.Marshal(string(b))
	}
	return Reply{Status: res.StatusCode, Body: b}, nil
}

func (w *Wallet) Get(ctx context.Context) (Reply, error) {
	return w.do(ctx, http.MethodGet, "/v1/agent/wallet", "", nil)
}

func (w *Wallet) Pay(ctx context.Context, key, to string, cents int64, memo string) (Reply, error) {
	return w.do(ctx, http.MethodPost, "/v1/agent/payments", key,
		map[string]any{"to_account": to, "amount": cents, "memo": memo})
}

func (w *Wallet) Payment(ctx context.Context, id string) (Reply, error) {
	return w.do(ctx, http.MethodGet, "/v1/agent/payments/"+id, "", nil)
}
