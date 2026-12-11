// Package loadtest fires concurrent transfers at the API, including retries
// with the same Idempotency-Key, then waits for the async side to catch up
// and checks the books balance.
package loadtest

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"math/rand/v2"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

func Main(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("loadtest", flag.ExitOnError)
	base := fs.String("url", "http://localhost:8080", "API base URL")
	accounts := fs.Int("accounts", 20, "accounts to create")
	n := fs.Int("n", 2000, "transfers to send")
	workers := fs.Int("c", 32, "concurrent clients")
	dupRate := fs.Float64("dup", 0.1, "share of transfers sent twice with the same key")
	fs.Parse(args)

	c := &client{base: *base, http: &http.Client{Timeout: 10 * time.Second}}
	run := fmt.Sprintf("%x", rand.Uint32())

	fmt.Printf("creating %d accounts with KES 10,000.00 each...\n", *accounts)
	ids := make([]string, *accounts)
	for i := range ids {
		var a struct{ ID string }
		if _, err := c.post(ctx, "/v1/accounts", "", map[string]any{"owner": fmt.Sprintf("load-%s-%d", run, i), "currency": "KES"}, &a); err != nil {
			return err
		}
		ids[i] = a.ID
		if _, err := c.post(ctx, "/v1/deposits", fmt.Sprintf("%s-dep-%d", run, i), map[string]any{"account_id": a.ID, "amount": 1_000_000}, nil); err != nil {
			return err
		}
	}

	fmt.Printf("sending %d transfers from %d clients (%.0f%% sent twice)...\n", *n, *workers, *dupRate*100)
	var (
		ok, replayed, insufficient, failed atomic.Int64
		mu                                 sync.Mutex
		lat                                []time.Duration
		next                               atomic.Int64
		wg                                 sync.WaitGroup
	)
	start := time.Now()
	for range *workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				i := next.Add(1)
				if i > int64(*n) || ctx.Err() != nil {
					return
				}
				from, to := rand.IntN(len(ids)), rand.IntN(len(ids)-1)
				if to >= from {
					to++
				}
				body := map[string]any{"from_account": ids[from], "to_account": ids[to], "amount": 100 + rand.Int64N(150_000)}
				key := fmt.Sprintf("%s-t-%d", run, i)
				sends := 1
				if rand.Float64() < *dupRate {
					sends = 2 // a client that timed out and retried
				}
				for range sends {
					t0 := time.Now()
					status, err := c.post(ctx, "/v1/transfers", key, body, nil)
					d := time.Since(t0)
					mu.Lock()
					lat = append(lat, d)
					mu.Unlock()
					switch {
					case err == nil && status == 201:
						ok.Add(1)
					case err == nil && status == 200:
						replayed.Add(1)
					case status == 422:
						insufficient.Add(1)
					default:
						failed.Add(1)
					}
				}
			}
		}()
	}
	wg.Wait()
	elapsed := time.Since(start)

	slices.Sort(lat)
	pct := func(p float64) time.Duration { return lat[int(float64(len(lat)-1)*p)].Round(100 * time.Microsecond) }
	fmt.Printf("\n  requests         %d in %s (%.0f req/s)\n", len(lat), elapsed.Round(time.Millisecond), float64(len(lat))/elapsed.Seconds())
	fmt.Printf("  committed        %d\n", ok.Load())
	fmt.Printf("  replayed (dup)   %d   same key, money moved once\n", replayed.Load())
	fmt.Printf("  insufficient     %d   rejected, nothing moved\n", insufficient.Load())
	fmt.Printf("  errors           %d\n", failed.Load())
	fmt.Printf("  latency          p50 %s   p95 %s   p99 %s\n", pct(.5), pct(.95), pct(.99))

	fmt.Printf("\nwaiting for the relay and projector to catch up...\n")
	t0 := time.Now()
	var a map[string]int64
	for {
		if _, err := c.get(ctx, "/v1/audit", &a); err != nil {
			return err
		}
		if a["outbox_pending"] == 0 && a["read_model_behind"] == 0 {
			break
		}
		if time.Since(t0) > time.Minute {
			return fmt.Errorf("async side still behind after a minute: %v", a)
		}
		time.Sleep(100 * time.Millisecond)
	}
	fmt.Printf("  caught up in %s\n\n", time.Since(t0).Round(time.Millisecond))
	fmt.Printf("audit\n")
	fmt.Printf("  sum of all balances     %d   (must be 0)\n", a["total_balance"])
	fmt.Printf("  accounts != entries     %d   (must be 0)\n", a["mismatched_accounts"])
	fmt.Printf("  unbalanced transfers    %d   (must be 0)\n", a["unbalanced_transfers"])
	fmt.Printf("  outbox pending          %d\n", a["outbox_pending"])
	fmt.Printf("  read model behind       %d\n", a["read_model_behind"])
	if a["total_balance"] != 0 || a["mismatched_accounts"] != 0 || a["unbalanced_transfers"] != 0 || failed.Load() != 0 {
		return fmt.Errorf("FAILED: the books do not balance or requests errored")
	}
	fmt.Println("\nPASS")
	return nil
}

type client struct {
	base string
	http *http.Client
}

func (c *client) post(ctx context.Context, path, key string, body, out any) (int, error) {
	b, _ := json.Marshal(body)
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, c.base+path, bytes.NewReader(b))
	req.Header.Set("Content-Type", "application/json")
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	return c.do(req, out)
}

func (c *client) get(ctx context.Context, path string, out any) (int, error) {
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, c.base+path, nil)
	return c.do(req, out)
}

func (c *client) do(req *http.Request, out any) (int, error) {
	resp, err := c.http.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 500 {
		return resp.StatusCode, fmt.Errorf("%s %s: %s", req.Method, req.URL.Path, resp.Status)
	}
	if out != nil && resp.StatusCode < 300 {
		return resp.StatusCode, json.NewDecoder(resp.Body).Decode(out)
	}
	return resp.StatusCode, nil
}
