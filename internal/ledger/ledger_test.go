package ledger_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"testing"

	"github.com/google/uuid"

	"github.com/weeserious/mkoba/internal/ledger"
	"github.com/weeserious/mkoba/internal/testdb"
)

func setup(t *testing.T, n int, each int64) (*ledger.Ledger, []uuid.UUID, func() ledger.Audit) {
	t.Helper()
	pool := testdb.New(t)
	l := ledger.New(pool)
	ctx := context.Background()
	ids := make([]uuid.UUID, n)
	for i := range ids {
		a, err := l.CreateAccount(ctx, fmt.Sprintf("acc-%d", i), "KES")
		if err != nil {
			t.Fatal(err)
		}
		ids[i] = a.ID
		if each > 0 {
			if _, err := l.Deposit(ctx, "seed-"+a.ID.String(), a.ID, each); err != nil {
				t.Fatal(err)
			}
		}
	}
	audit := func() ledger.Audit {
		a, err := l.Audit(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return a
	}
	return l, ids, audit
}

func balance(t *testing.T, l *ledger.Ledger, id uuid.UUID) int64 {
	t.Helper()
	a, err := l.Account(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	return a.Balance
}

func assertBooksBalance(t *testing.T, a ledger.Audit) {
	t.Helper()
	if a.TotalBalance != 0 || a.Mismatched != 0 || a.Unbalanced != 0 {
		t.Fatalf("books don't balance: %+v", a)
	}
}

func TestTransferMovesMoneyAndWritesOutbox(t *testing.T) {
	l, ids, audit := setup(t, 2, 10_000)
	tr, err := l.Transfer(context.Background(), "k1", ids[0], ids[1], 2_500)
	if err != nil {
		t.Fatal(err)
	}
	if tr.Replayed {
		t.Fatal("first request reported as a replay")
	}
	if b := balance(t, l, ids[0]); b != 7_500 {
		t.Errorf("sender balance = %d, want 7500", b)
	}
	if b := balance(t, l, ids[1]); b != 12_500 {
		t.Errorf("receiver balance = %d, want 12500", b)
	}
	a := audit()
	assertBooksBalance(t, a)
	// 2 deposits + 1 transfer, each with an outbox event
	if a.Transfers != 3 || a.OutboxPending != 3 {
		t.Errorf("transfers=%d outbox=%d, want 3 and 3", a.Transfers, a.OutboxPending)
	}
}

func TestInsufficientFundsChangesNothing(t *testing.T) {
	l, ids, audit := setup(t, 2, 1_000)
	_, err := l.Transfer(context.Background(), "k1", ids[0], ids[1], 1_001)
	if !errors.Is(err, ledger.ErrInsufficientFunds) {
		t.Fatalf("err = %v, want insufficient funds", err)
	}
	a := audit()
	if balance(t, l, ids[0]) != 1_000 || a.Transfers != 2 || a.OutboxPending != 2 {
		t.Fatalf("a rejected transfer left a trace: %+v", a)
	}
}

func TestValidation(t *testing.T) {
	l, ids, _ := setup(t, 2, 1_000)
	ctx := context.Background()
	usd, _ := l.CreateAccount(ctx, "usd", "USD")
	cases := []struct {
		name     string
		from, to uuid.UUID
		amount   int64
		want     error
	}{
		{"zero", ids[0], ids[1], 0, ledger.ErrBadAmount},
		{"negative", ids[0], ids[1], -5, ledger.ErrBadAmount},
		{"self", ids[0], ids[0], 5, ledger.ErrSameAccount},
		{"missing", ids[0], uuid.New(), 5, ledger.ErrNotFound},
		{"currency", ids[0], usd.ID, 5, ledger.ErrCurrencyMismatch},
	}
	for i, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := l.Transfer(ctx, fmt.Sprintf("v%d", i), c.from, c.to, c.amount)
			if !errors.Is(err, c.want) {
				t.Fatalf("err = %v, want %v", err, c.want)
			}
		})
	}
}

func TestIdempotencyKey(t *testing.T) {
	l, ids, audit := setup(t, 2, 10_000)
	ctx := context.Background()
	first, err := l.Transfer(ctx, "same-key", ids[0], ids[1], 1_000)
	if err != nil {
		t.Fatal(err)
	}
	again, err := l.Transfer(ctx, "same-key", ids[0], ids[1], 1_000)
	if err != nil {
		t.Fatal(err)
	}
	if !again.Replayed || again.ID != first.ID {
		t.Fatalf("retry should replay the first transfer: %+v", again)
	}
	if b := balance(t, l, ids[0]); b != 9_000 {
		t.Fatalf("money moved twice: balance %d", b)
	}
	if _, err := l.Transfer(ctx, "same-key", ids[0], ids[1], 5_000); !errors.Is(err, ledger.ErrKeyReused) {
		t.Fatalf("same key, different amount: err = %v, want ErrKeyReused", err)
	}
	assertBooksBalance(t, audit())
}

// Twenty clients send the very same request at the same instant. Exactly one
// transfer may happen; the rest must get it back as a replay.
func TestConcurrentSameKey(t *testing.T) {
	l, ids, audit := setup(t, 2, 10_000)
	var wg sync.WaitGroup
	results := make(chan ledger.Transfer, 20)
	for range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			tr, err := l.Transfer(context.Background(), "race", ids[0], ids[1], 100)
			if err != nil {
				t.Error(err)
				return
			}
			results <- tr
		}()
	}
	wg.Wait()
	close(results)
	var fresh int
	var id uuid.UUID
	for tr := range results {
		if !tr.Replayed {
			fresh++
		}
		if id == uuid.Nil {
			id = tr.ID
		} else if tr.ID != id {
			t.Fatal("clients got different transfers for the same key")
		}
	}
	if fresh != 1 {
		t.Fatalf("%d fresh transfers, want exactly 1", fresh)
	}
	if b := balance(t, l, ids[0]); b != 9_900 {
		t.Fatalf("balance %d, want 9900", b)
	}
	assertBooksBalance(t, audit())
}

// Opposite-direction transfers between the same two accounts at once: the
// classic deadlock. Locking in id order means none.
func TestNoDeadlockBothDirections(t *testing.T) {
	l, ids, audit := setup(t, 2, 1_000_000)
	var wg sync.WaitGroup
	for i := range 200 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			from, to := ids[0], ids[1]
			if i%2 == 1 {
				from, to = to, from
			}
			if _, err := l.Transfer(context.Background(), fmt.Sprintf("d%d", i), from, to, 10); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if b0, b1 := balance(t, l, ids[0]), balance(t, l, ids[1]); b0 != 1_000_000 || b1 != 1_000_000 {
		t.Fatalf("balances %d/%d, want both unchanged", b0, b1)
	}
	assertBooksBalance(t, audit())
}

// Lots of random transfers between few accounts, many of them overdrawing.
// Afterwards: nobody negative, books balance, every account's balance equals
// the sum of its entries.
func TestConcurrentRandomTransfers(t *testing.T) {
	l, ids, audit := setup(t, 8, 5_000)
	var wg sync.WaitGroup
	var mu sync.Mutex
	insufficient := 0
	for i := range 400 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			f, to := rand.IntN(len(ids)), rand.IntN(len(ids)-1)
			if to >= f {
				to++
			}
			_, err := l.Transfer(context.Background(), fmt.Sprintf("r%d", i), ids[f], ids[to], 1+rand.Int64N(3_000))
			if errors.Is(err, ledger.ErrInsufficientFunds) {
				mu.Lock()
				insufficient++
				mu.Unlock()
				return
			}
			if err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	var total int64
	for _, id := range ids {
		b := balance(t, l, id)
		if b < 0 {
			t.Fatalf("account went negative: %d", b)
		}
		total += b
	}
	if total != int64(len(ids))*5_000 {
		t.Fatalf("money created or destroyed: total %d", total)
	}
	assertBooksBalance(t, audit())
	t.Logf("%d of 400 rejected for insufficient funds", insufficient)
}
