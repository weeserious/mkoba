package projector

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/weeserious/mkoba/internal/events"
	"github.com/weeserious/mkoba/internal/testdb"
)

// Kafka delivers at least once. The same event twice must count once.
func TestDuplicateEventAppliedOnce(t *testing.T) {
	pool := testdb.New(t)
	p := &Projector{Pool: pool, Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	ctx := context.Background()
	ev := events.TransferCompleted{EventID: uuid.New(), TransferID: uuid.New(), Kind: "transfer",
		From: uuid.New(), To: uuid.New(), Amount: 700, Currency: "KES",
		FromBalance: 300, ToBalance: 1700, At: time.Now()}

	first, err := p.apply(ctx, ev)
	if err != nil || !first {
		t.Fatalf("first apply: applied=%v err=%v", first, err)
	}
	second, err := p.apply(ctx, ev)
	if err != nil || second {
		t.Fatalf("second apply: applied=%v err=%v, want skipped", second, err)
	}

	var rows, out, in int64
	if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM activity`).Scan(&rows); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `SELECT money_out FROM daily_totals WHERE account_id = $1`, ev.From).Scan(&out); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `SELECT money_in FROM daily_totals WHERE account_id = $1`, ev.To).Scan(&in); err != nil {
		t.Fatal(err)
	}
	if rows != 2 || out != 700 || in != 700 {
		t.Fatalf("activity rows=%d out=%d in=%d, want 2/700/700", rows, out, in)
	}
}
