// Package ledger moves money between accounts with double-entry bookkeeping.
package ledger

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"

	"github.com/weeserious/mkoba/internal/events"
	"github.com/weeserious/mkoba/internal/telemetry"
)

var (
	ErrNotFound          = errors.New("account not found")
	ErrInsufficientFunds = errors.New("insufficient funds")
	ErrCurrencyMismatch  = errors.New("accounts are in different currencies")
	ErrSameAccount       = errors.New("cannot transfer to the same account")
	ErrBadAmount         = errors.New("amount must be a positive whole number of cents")
	// The same Idempotency-Key was used for a different request.
	ErrKeyReused = errors.New("idempotency key already used for a different request")
)

type Ledger struct{ pool *pgxpool.Pool }

func New(pool *pgxpool.Pool) *Ledger { return &Ledger{pool: pool} }

type Account struct {
	ID        uuid.UUID `json:"id"`
	Owner     string    `json:"owner"`
	Currency  string    `json:"currency"`
	Kind      string    `json:"kind"`
	Balance   int64     `json:"balance"`
	CreatedAt time.Time `json:"created_at"`
}

type Transfer struct {
	ID        uuid.UUID `json:"id"`
	Kind      string    `json:"kind"`
	From      uuid.UUID `json:"from_account"`
	To        uuid.UUID `json:"to_account"`
	Amount    int64     `json:"amount"`
	Currency  string    `json:"currency"`
	CreatedAt time.Time `json:"created_at"`
	// True when this response is a replay of an earlier request with the
	// same Idempotency-Key.
	Replayed bool `json:"replayed"`
}

type Entry struct {
	ID           int64     `json:"id"`
	TransferID   uuid.UUID `json:"transfer_id"`
	Amount       int64     `json:"amount"`
	BalanceAfter int64     `json:"balance_after"`
	CreatedAt    time.Time `json:"created_at"`
}

func (l *Ledger) CreateAccount(ctx context.Context, owner, currency string) (Account, error) {
	var a Account
	err := l.pool.QueryRow(ctx, `
		INSERT INTO accounts (owner, currency) VALUES ($1, $2)
		RETURNING id, owner, currency, kind, balance, created_at`, owner, currency).
		Scan(&a.ID, &a.Owner, &a.Currency, &a.Kind, &a.Balance, &a.CreatedAt)
	return a, err
}

func (l *Ledger) Account(ctx context.Context, id uuid.UUID) (Account, error) {
	var a Account
	err := l.pool.QueryRow(ctx, `
		SELECT id, owner, currency, kind, balance, created_at FROM accounts WHERE id = $1`, id).
		Scan(&a.ID, &a.Owner, &a.Currency, &a.Kind, &a.Balance, &a.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return a, ErrNotFound
	}
	return a, err
}

func (l *Ledger) Entries(ctx context.Context, account uuid.UUID, limit int) ([]Entry, error) {
	rows, err := l.pool.Query(ctx, `
		SELECT id, transfer_id, amount, balance_after, created_at FROM entries
		WHERE account_id = $1 ORDER BY id DESC LIMIT $2`, account, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (Entry, error) {
		var e Entry
		err := r.Scan(&e.ID, &e.TransferID, &e.Amount, &e.BalanceAfter, &e.CreatedAt)
		return e, err
	})
}

// treasury returns the system account for a currency, creating it the first
// time. ON CONFLICT makes concurrent first deposits safe.
func (l *Ledger) treasury(ctx context.Context, currency string) (uuid.UUID, error) {
	var id uuid.UUID
	err := l.pool.QueryRow(ctx, `
		INSERT INTO accounts (owner, currency, kind) VALUES ('treasury', $1, 'system')
		ON CONFLICT (currency) WHERE kind = 'system' DO UPDATE SET owner = accounts.owner
		RETURNING id`, currency).Scan(&id)
	return id, err
}

// Deposit puts money into an account from the treasury: how money enters the
// system (in real life, behind an M-Pesa or card callback).
func (l *Ledger) Deposit(ctx context.Context, key string, to uuid.UUID, amount int64) (Transfer, error) {
	acc, err := l.Account(ctx, to)
	if err != nil {
		return Transfer{}, err
	}
	t, err := l.treasury(ctx, acc.Currency)
	if err != nil {
		return Transfer{}, err
	}
	return l.move(ctx, key, "deposit", t, to, amount)
}

func (l *Ledger) Transfer(ctx context.Context, key string, from, to uuid.UUID, amount int64) (Transfer, error) {
	return l.move(ctx, key, "transfer", from, to, amount)
}

func (l *Ledger) move(ctx context.Context, key, kind string, from, to uuid.UUID, amount int64) (Transfer, error) {
	ctx, span := telemetry.Tracer().Start(ctx, "ledger."+kind)
	defer span.End()
	span.SetAttributes(attribute.String("from", from.String()), attribute.String("to", to.String()),
		attribute.Int64("amount", amount))

	t, err := l.moveTx(ctx, key, kind, from, to, amount)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		return t, err
	}
	span.SetAttributes(attribute.String("transfer_id", t.ID.String()), attribute.Bool("replayed", t.Replayed))
	return t, nil
}

func (l *Ledger) moveTx(ctx context.Context, key, kind string, from, to uuid.UUID, amount int64) (Transfer, error) {
	if amount <= 0 {
		return Transfer{}, ErrBadAmount
	}
	if from == to {
		return Transfer{}, ErrSameAccount
	}
	hash := requestHash(kind, from, to, amount)

	// A retry of something already done: answer from the record, touch nothing.
	if t, ok, err := l.byKey(ctx, key, hash); err != nil || ok {
		return t, err
	}

	tx, err := l.pool.Begin(ctx)
	if err != nil {
		return Transfer{}, err
	}
	defer tx.Rollback(ctx)

	// Lock both accounts, always in the same (id) order. Two transfers going
	// A->B and B->A at the same moment would otherwise deadlock.
	rows, err := tx.Query(ctx, `
		SELECT id, currency, kind, balance FROM accounts
		WHERE id = ANY($1) ORDER BY id FOR UPDATE`, []uuid.UUID{from, to})
	if err != nil {
		return Transfer{}, err
	}
	type locked struct {
		currency, kind string
		balance        int64
	}
	accts := map[uuid.UUID]locked{}
	for rows.Next() {
		var id uuid.UUID
		var a locked
		if err := rows.Scan(&id, &a.currency, &a.kind, &a.balance); err != nil {
			rows.Close()
			return Transfer{}, err
		}
		accts[id] = a
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return Transfer{}, err
	}
	src, ok1 := accts[from]
	dst, ok2 := accts[to]
	switch {
	case !ok1 || !ok2:
		return Transfer{}, ErrNotFound
	case src.currency != dst.currency:
		return Transfer{}, ErrCurrencyMismatch
	case src.kind == "user" && src.balance < amount:
		return Transfer{}, ErrInsufficientFunds
	}

	var t Transfer
	err = tx.QueryRow(ctx, `
		INSERT INTO transfers (idempotency_key, request_hash, from_account, to_account, amount, currency, kind)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		RETURNING id, kind, from_account, to_account, amount, currency, created_at`,
		key, hash, from, to, amount, src.currency, kind).
		Scan(&t.ID, &t.Kind, &t.From, &t.To, &t.Amount, &t.Currency, &t.CreatedAt)
	if isUniqueViolation(err) {
		// The same key raced us and won. Use its result.
		tx.Rollback(ctx)
		t, _, err := l.byKey(ctx, key, hash)
		return t, err
	}
	if err != nil {
		return Transfer{}, err
	}

	fromAfter, toAfter := src.balance-amount, dst.balance+amount
	if _, err := tx.Exec(ctx, `
		UPDATE accounts SET balance = CASE id WHEN $1 THEN $2::bigint WHEN $3 THEN $4::bigint END
		WHERE id IN ($1, $3)`, from, fromAfter, to, toAfter); err != nil {
		return Transfer{}, err
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO entries (transfer_id, account_id, amount, balance_after) VALUES
		($1, $2, $3, $4), ($1, $5, $6, $7)`,
		t.ID, from, -amount, fromAfter, to, amount, toAfter); err != nil {
		return Transfer{}, err
	}

	ev := events.TransferCompleted{EventID: uuid.New(), TransferID: t.ID, Kind: kind, From: from, To: to,
		Amount: amount, Currency: t.Currency, FromBalance: fromAfter, ToBalance: toAfter, At: t.CreatedAt}
	payload, _ := json.Marshal(ev)
	headers, _ := json.Marshal(telemetry.Inject(ctx))
	if _, err := tx.Exec(ctx, `
		INSERT INTO outbox (event_id, topic, key, payload, headers) VALUES ($1, $2, $3, $4, $5)`,
		ev.EventID, events.TopicTransfers, t.ID.String(), payload, headers); err != nil {
		return Transfer{}, err
	}
	// Wake the relay now rather than at its next poll.
	if _, err := tx.Exec(ctx, `SELECT pg_notify('outbox', '')`); err != nil {
		return Transfer{}, err
	}
	return t, tx.Commit(ctx)
}

func (l *Ledger) byKey(ctx context.Context, key, hash string) (Transfer, bool, error) {
	var t Transfer
	var storedHash string
	err := l.pool.QueryRow(ctx, `
		SELECT id, kind, from_account, to_account, amount, currency, created_at, request_hash
		FROM transfers WHERE idempotency_key = $1`, key).
		Scan(&t.ID, &t.Kind, &t.From, &t.To, &t.Amount, &t.Currency, &t.CreatedAt, &storedHash)
	if errors.Is(err, pgx.ErrNoRows) {
		return t, false, nil
	}
	if err != nil {
		return t, false, err
	}
	if storedHash != hash {
		return Transfer{}, true, ErrKeyReused
	}
	t.Replayed = true
	return t, true, nil
}

func requestHash(kind string, from, to uuid.UUID, amount int64) string {
	h := sha256.Sum256([]byte(fmt.Sprintf("%s|%s|%s|%d", kind, from, to, amount)))
	return hex.EncodeToString(h[:])
}

func isUniqueViolation(err error) bool {
	var pg *pgconn.PgError
	return errors.As(err, &pg) && pg.Code == "23505"
}

// Audit checks the books. Both numbers must be zero, always.
type Audit struct {
	// Sum of every balance. Double-entry means this is 0.
	TotalBalance int64 `json:"total_balance"`
	// Accounts whose balance differs from the sum of their entries.
	Mismatched int `json:"mismatched_accounts"`
	// Transfers whose two entries don't cancel out.
	Unbalanced      int `json:"unbalanced_transfers"`
	Accounts        int `json:"accounts"`
	Transfers       int `json:"transfers"`
	OutboxPending   int `json:"outbox_pending"`
	ReadModelBehind int `json:"read_model_behind"`
}

func (l *Ledger) Audit(ctx context.Context) (Audit, error) {
	var a Audit
	err := l.pool.QueryRow(ctx, `
		SELECT
		  (SELECT COALESCE(SUM(balance), 0) FROM accounts),
		  (SELECT COUNT(*) FROM accounts a WHERE a.balance <> (SELECT COALESCE(SUM(amount), 0) FROM entries e WHERE e.account_id = a.id)),
		  (SELECT COUNT(*) FROM (SELECT transfer_id FROM entries GROUP BY transfer_id HAVING SUM(amount) <> 0 OR COUNT(*) <> 2) x),
		  (SELECT COUNT(*) FROM accounts),
		  (SELECT COUNT(*) FROM transfers),
		  (SELECT COUNT(*) FROM outbox WHERE published_at IS NULL),
		  (SELECT COUNT(*) FROM transfers) - (SELECT COUNT(*) FROM processed_events)`).
		Scan(&a.TotalBalance, &a.Mismatched, &a.Unbalanced, &a.Accounts, &a.Transfers, &a.OutboxPending, &a.ReadModelBehind)
	return a, err
}
