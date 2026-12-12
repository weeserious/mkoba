package ledger

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

var (
	ErrNoMandate     = errors.New("no such mandate")
	ErrRevoked       = errors.New("this mandate has been revoked")
	ErrBadMandate    = errors.New("invalid mandate")
	ErrNotPending    = errors.New("this payment is not waiting for approval")
	ErrNoRequest     = errors.New("no such payment")
	ErrRequestReused = errors.New("idempotency key already used for a different payment")
)

const (
	StatusPending  = "pending"
	StatusMoving   = "moving"
	StatusDone     = "done"
	StatusRefused  = "refused"
	StatusRejected = "rejected"
)

type Payee struct {
	AccountID uuid.UUID `json:"account_id"`
	Label     string    `json:"label"`
}

type Mandate struct {
	ID          uuid.UUID  `json:"id"`
	AccountID   uuid.UUID  `json:"account_id"`
	Name        string     `json:"name"`
	PerPayment  int64      `json:"per_payment"`
	PerDay      int64      `json:"per_day"`
	ApproveOver int64      `json:"approve_over"`
	Payees      []Payee    `json:"payees"`
	RevokedAt   *time.Time `json:"revoked_at"`
	CreatedAt   time.Time  `json:"created_at"`
}

type NewMandate struct {
	AccountID   uuid.UUID
	Name        string
	PerPayment  int64
	PerDay      int64
	ApproveOver int64
	Payees      []Payee
}

type Tokens struct {
	Agent string `json:"agent_token"`
	Owner string `json:"owner_token"`
}

type Request struct {
	ID         uuid.UUID  `json:"id"`
	MandateID  uuid.UUID  `json:"mandate_id"`
	To         uuid.UUID  `json:"to_account"`
	Amount     int64      `json:"amount"`
	Memo       string     `json:"memo"`
	Status     string     `json:"status"`
	Reason     string     `json:"reason"`
	TransferID *uuid.UUID `json:"transfer_id"`
	CreatedAt  time.Time  `json:"created_at"`
	DecidedAt  *time.Time `json:"decided_at"`
	Replayed   bool       `json:"replayed"`
}

const day = `(date_trunc('day', now() AT TIME ZONE 'Africa/Nairobi') AT TIME ZONE 'Africa/Nairobi')`

func newToken(prefix string) (string, string) {
	b := make([]byte, 24)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	t := prefix + base64.RawURLEncoding.EncodeToString(b)
	return t, hashToken(t)
}

func hashToken(t string) string {
	h := sha256.Sum256([]byte(t))
	return hex.EncodeToString(h[:])
}

func (l *Ledger) CreateMandate(ctx context.Context, in NewMandate) (Mandate, Tokens, error) {
	switch {
	case in.Name == "" || len(in.Name) > 100:
		return Mandate{}, Tokens{}, fmt.Errorf("%w: name is required (up to 100 characters)", ErrBadMandate)
	case in.PerPayment <= 0:
		return Mandate{}, Tokens{}, fmt.Errorf("%w: per_payment must be positive", ErrBadMandate)
	case in.PerDay < in.PerPayment:
		return Mandate{}, Tokens{}, fmt.Errorf("%w: per_day can't be below per_payment", ErrBadMandate)
	case in.ApproveOver < 0:
		return Mandate{}, Tokens{}, fmt.Errorf("%w: approve_over can't be negative", ErrBadMandate)
	case len(in.Payees) == 0 || len(in.Payees) > 20:
		return Mandate{}, Tokens{}, fmt.Errorf("%w: give between 1 and 20 payees", ErrBadMandate)
	}
	owner, err := l.Account(ctx, in.AccountID)
	if err != nil {
		return Mandate{}, Tokens{}, err
	}
	if owner.Kind != "user" {
		return Mandate{}, Tokens{}, fmt.Errorf("%w: mandates are for user accounts", ErrBadMandate)
	}
	seen := map[uuid.UUID]bool{}
	for _, p := range in.Payees {
		if p.Label == "" || len(p.Label) > 100 {
			return Mandate{}, Tokens{}, fmt.Errorf("%w: every payee needs a label (up to 100 characters)", ErrBadMandate)
		}
		if p.AccountID == in.AccountID || seen[p.AccountID] {
			return Mandate{}, Tokens{}, fmt.Errorf("%w: payees must be different accounts, not the mandate's own", ErrBadMandate)
		}
		seen[p.AccountID] = true
		a, err := l.Account(ctx, p.AccountID)
		if err != nil {
			return Mandate{}, Tokens{}, fmt.Errorf("%w: payee %s not found", ErrBadMandate, p.AccountID)
		}
		if a.Currency != owner.Currency || a.Kind != "user" {
			return Mandate{}, Tokens{}, fmt.Errorf("%w: payee %s must be a %s user account", ErrBadMandate, p.AccountID, owner.Currency)
		}
	}

	agent, agentHash := newToken("mka_")
	ownerTok, ownerHash := newToken("mko_")
	tx, err := l.pool.Begin(ctx)
	if err != nil {
		return Mandate{}, Tokens{}, err
	}
	defer tx.Rollback(ctx)
	m := Mandate{AccountID: in.AccountID, Name: in.Name, PerPayment: in.PerPayment, PerDay: in.PerDay,
		ApproveOver: in.ApproveOver, Payees: in.Payees}
	err = tx.QueryRow(ctx, `
		INSERT INTO mandates (account_id, name, agent_hash, owner_hash, per_payment, per_day, approve_over)
		VALUES ($1, $2, $3, $4, $5, $6, $7) RETURNING id, created_at`,
		in.AccountID, in.Name, agentHash, ownerHash, in.PerPayment, in.PerDay, in.ApproveOver).Scan(&m.ID, &m.CreatedAt)
	if err != nil {
		return Mandate{}, Tokens{}, err
	}
	for _, p := range in.Payees {
		if _, err := tx.Exec(ctx, `INSERT INTO mandate_payees (mandate_id, account_id, label) VALUES ($1, $2, $3)`,
			m.ID, p.AccountID, p.Label); err != nil {
			return Mandate{}, Tokens{}, err
		}
	}
	return m, Tokens{Agent: agent, Owner: ownerTok}, tx.Commit(ctx)
}

func (l *Ledger) MandateByAgentToken(ctx context.Context, token string) (Mandate, error) {
	return l.mandateWhere(ctx, `agent_hash = $1`, hashToken(token))
}

func (l *Ledger) MandateByOwnerToken(ctx context.Context, token string) (Mandate, error) {
	return l.mandateWhere(ctx, `owner_hash = $1`, hashToken(token))
}

func (l *Ledger) mandateWhere(ctx context.Context, where string, arg any) (Mandate, error) {
	var m Mandate
	err := l.pool.QueryRow(ctx, `
		SELECT id, account_id, name, per_payment, per_day, approve_over, revoked_at, created_at
		FROM mandates WHERE `+where, arg).
		Scan(&m.ID, &m.AccountID, &m.Name, &m.PerPayment, &m.PerDay, &m.ApproveOver, &m.RevokedAt, &m.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return m, ErrNoMandate
	}
	if err != nil {
		return m, err
	}
	rows, err := l.pool.Query(ctx, `SELECT account_id, label FROM mandate_payees WHERE mandate_id = $1 ORDER BY label`, m.ID)
	if err != nil {
		return m, err
	}
	m.Payees, err = pgx.CollectRows(rows, func(r pgx.CollectableRow) (Payee, error) {
		var p Payee
		return p, r.Scan(&p.AccountID, &p.Label)
	})
	return m, err
}

func (l *Ledger) SpentToday(ctx context.Context, mandate uuid.UUID) (int64, error) {
	var n int64
	err := l.pool.QueryRow(ctx, `
		SELECT COALESCE(SUM(amount), 0) FROM mandate_requests
		WHERE mandate_id = $1 AND status IN ('pending', 'moving', 'done') AND created_at >= `+day, mandate).Scan(&n)
	return n, err
}

func (l *Ledger) Pay(ctx context.Context, m Mandate, key string, to uuid.UUID, amount int64, memo string) (Request, error) {
	if len(memo) > 200 {
		memo = memo[:200]
	}
	if amount <= 0 {
		return Request{}, ErrBadAmount
	}
	tx, err := l.pool.Begin(ctx)
	if err != nil {
		return Request{}, err
	}
	defer tx.Rollback(ctx)

	var revoked *time.Time
	var perPayment, perDay, approveOver int64
	if err := tx.QueryRow(ctx, `SELECT revoked_at, per_payment, per_day, approve_over FROM mandates WHERE id = $1 FOR UPDATE`, m.ID).
		Scan(&revoked, &perPayment, &perDay, &approveOver); err != nil {
		return Request{}, err
	}

	if r, ok, err := requestByKey(ctx, tx, m.ID, key); err != nil || ok {
		if err != nil {
			return Request{}, err
		}
		if r.To != to || r.Amount != amount {
			return Request{}, ErrRequestReused
		}
		if err := tx.Commit(ctx); err != nil {
			return Request{}, err
		}
		r.Replayed = true
		if r.Status == StatusMoving {
			return l.finish(ctx, m, r)
		}
		return r, nil
	}
	if revoked != nil {
		return Request{}, ErrRevoked
	}

	var allowed bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM mandate_payees WHERE mandate_id = $1 AND account_id = $2)`, m.ID, to).
		Scan(&allowed); err != nil {
		return Request{}, err
	}
	var spent int64
	if err := tx.QueryRow(ctx, `
		SELECT COALESCE(SUM(amount), 0) FROM mandate_requests
		WHERE mandate_id = $1 AND status IN ('pending', 'moving', 'done') AND created_at >= `+day, m.ID).Scan(&spent); err != nil {
		return Request{}, err
	}

	status, reason := StatusMoving, ""
	switch {
	case !allowed:
		status, reason = StatusRefused, "not one of this mandate's payees"
	case amount > perPayment:
		status, reason = StatusRefused, fmt.Sprintf("over the limit of %s per payment", money(perPayment))
	case spent+amount > perDay:
		status, reason = StatusRefused, fmt.Sprintf("over the daily limit of %s (%s left today)", money(perDay), money(max(perDay-spent, 0)))
	case amount > approveOver:
		status, reason = StatusPending, fmt.Sprintf("over %s, so the owner has to approve it", money(approveOver))
	}

	var r Request
	err = tx.QueryRow(ctx, `
		INSERT INTO mandate_requests (mandate_id, idempotency_key, to_account, amount, memo, status, reason, decided_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, CASE WHEN $6 = 'refused' THEN now() END)
		RETURNING `+requestCols, m.ID, key, to, amount, memo, status, reason).Scan(scanRequest(&r)...)
	if err != nil {
		return Request{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return Request{}, err
	}
	if r.Status == StatusMoving {
		return l.finish(ctx, m, r)
	}
	return r, nil
}

func (l *Ledger) finish(ctx context.Context, m Mandate, r Request) (Request, error) {
	t, err := l.Transfer(ctx, "mandate:"+r.ID.String(), m.AccountID, r.To, r.Amount)
	switch {
	case err == nil:
		err = l.pool.QueryRow(ctx, `
			UPDATE mandate_requests SET status = 'done', transfer_id = $2, decided_at = COALESCE(decided_at, now())
			WHERE id = $1 AND status = 'moving' RETURNING `+requestCols, r.ID, t.ID).Scan(scanRequest(&r)...)
		if errors.Is(err, pgx.ErrNoRows) {
			return l.request(ctx, m.ID, r.ID)
		}
	case errors.Is(err, ErrInsufficientFunds), errors.Is(err, ErrCurrencyMismatch), errors.Is(err, ErrNotFound):
		err = l.pool.QueryRow(ctx, `
			UPDATE mandate_requests SET status = 'refused', reason = $2, decided_at = now()
			WHERE id = $1 AND status = 'moving' RETURNING `+requestCols, r.ID, err.Error()).Scan(scanRequest(&r)...)
	}
	return r, err
}

func (l *Ledger) Decide(ctx context.Context, m Mandate, id uuid.UUID, approve bool) (Request, error) {
	tx, err := l.pool.Begin(ctx)
	if err != nil {
		return Request{}, err
	}
	defer tx.Rollback(ctx)
	var revoked *time.Time
	if err := tx.QueryRow(ctx, `SELECT revoked_at FROM mandates WHERE id = $1 FOR UPDATE`, m.ID).Scan(&revoked); err != nil {
		return Request{}, err
	}
	var status string
	err = tx.QueryRow(ctx, `SELECT status FROM mandate_requests WHERE id = $1 AND mandate_id = $2 FOR UPDATE`, id, m.ID).Scan(&status)
	if errors.Is(err, pgx.ErrNoRows) {
		return Request{}, ErrNoRequest
	}
	if err != nil {
		return Request{}, err
	}
	if status != StatusPending {
		return Request{}, ErrNotPending
	}
	if approve && revoked != nil {
		return Request{}, ErrRevoked
	}
	next, reason := StatusMoving, ""
	if !approve {
		next, reason = StatusRejected, "rejected by the owner"
	}
	var r Request
	if err := tx.QueryRow(ctx, `
		UPDATE mandate_requests SET status = $2, reason = $3, decided_at = now() WHERE id = $1 RETURNING `+requestCols,
		id, next, reason).Scan(scanRequest(&r)...); err != nil {
		return Request{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return Request{}, err
	}
	if r.Status == StatusMoving {
		return l.finish(ctx, m, r)
	}
	return r, nil
}

func (l *Ledger) Revoke(ctx context.Context, m Mandate) error {
	_, err := l.pool.Exec(ctx, `UPDATE mandates SET revoked_at = COALESCE(revoked_at, now()) WHERE id = $1`, m.ID)
	if err != nil {
		return err
	}
	_, err = l.pool.Exec(ctx, `
		UPDATE mandate_requests SET status = 'rejected', reason = 'mandate revoked', decided_at = now()
		WHERE mandate_id = $1 AND status = 'pending'`, m.ID)
	return err
}

func (l *Ledger) Requests(ctx context.Context, mandate uuid.UUID, limit int) ([]Request, error) {
	rows, err := l.pool.Query(ctx, `SELECT `+requestCols+` FROM mandate_requests WHERE mandate_id = $1 ORDER BY created_at DESC, id LIMIT $2`, mandate, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (Request, error) {
		var r Request
		return r, row.Scan(scanRequest(&r)...)
	})
}

func (l *Ledger) Request(ctx context.Context, mandate, id uuid.UUID) (Request, error) {
	return l.request(ctx, mandate, id)
}

func (l *Ledger) request(ctx context.Context, mandate, id uuid.UUID) (Request, error) {
	var r Request
	err := l.pool.QueryRow(ctx, `SELECT `+requestCols+` FROM mandate_requests WHERE id = $1 AND mandate_id = $2`, id, mandate).
		Scan(scanRequest(&r)...)
	if errors.Is(err, pgx.ErrNoRows) {
		return r, ErrNoRequest
	}
	return r, err
}

const requestCols = `id, mandate_id, to_account, amount, memo, status, reason, transfer_id, created_at, decided_at`

func scanRequest(r *Request) []any {
	return []any{&r.ID, &r.MandateID, &r.To, &r.Amount, &r.Memo, &r.Status, &r.Reason, &r.TransferID, &r.CreatedAt, &r.DecidedAt}
}

func requestByKey(ctx context.Context, tx pgx.Tx, mandate uuid.UUID, key string) (Request, bool, error) {
	var r Request
	err := tx.QueryRow(ctx, `SELECT `+requestCols+` FROM mandate_requests WHERE mandate_id = $1 AND idempotency_key = $2`, mandate, key).
		Scan(scanRequest(&r)...)
	if errors.Is(err, pgx.ErrNoRows) {
		return r, false, nil
	}
	return r, err == nil, err
}

func money(cents int64) string {
	return fmt.Sprintf("KES %d.%02d", cents/100, cents%100)
}
