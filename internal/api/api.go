// Package api is the HTTP interface to the ledger.
package api

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"regexp"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel/trace"

	"github.com/weeserious/mkoba/internal/ledger"
)

var (
	moves = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "mkoba_transfers_total", Help: "Transfer and deposit requests, by result."},
		[]string{"kind", "result"})
	moveSeconds = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name: "mkoba_transfer_duration_seconds", Help: "Time to commit a transfer or deposit.",
		Buckets: []float64{.002, .005, .01, .025, .05, .1, .25, .5, 1}}, []string{"kind"})
)

func init() { prometheus.MustRegister(moves, moveSeconds) }

type Server struct {
	Ledger *ledger.Ledger
	Pool   *pgxpool.Pool
	Log    *slog.Logger
	// MaxDeposit caps a single deposit, in cents. 0 means no cap. The public
	// demo sets one so nobody can mint absurd balances.
	MaxDeposit int64
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	// Name each span after its route ("POST /v1/transfers"), not the raw
	// path, so traces group properly.
	route := func(pattern string, h http.HandlerFunc) {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
			span := trace.SpanFromContext(r.Context())
			span.SetName(pattern)
			// Lets a client (or the demo page) look the request up in Jaeger.
			if sc := span.SpanContext(); sc.HasTraceID() {
				w.Header().Set("Trace-Id", sc.TraceID().String())
			}
			h(w, r)
		})
	}
	route("POST /v1/accounts", s.createAccount)
	route("GET /v1/accounts/{id}", s.getAccount)
	route("GET /v1/accounts/{id}/entries", s.entries)
	route("GET /v1/accounts/{id}/activity", s.activity)
	route("POST /v1/deposits", s.deposit)
	route("POST /v1/transfers", s.transfer)
	route("GET /v1/audit", s.audit)
	s.mandateRoutes(route)
	mux.HandleFunc("GET /{$}", page)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { w.Write([]byte("ok\n")) })
	mux.HandleFunc("GET /readyz", s.ready)
	mux.Handle("GET /metrics", promhttp.Handler())
	return otelhttp.NewHandler(mux, "http",
		otelhttp.WithFilter(func(r *http.Request) bool {
			return r.URL.Path != "/" && r.URL.Path != "/metrics" && r.URL.Path != "/healthz" && r.URL.Path != "/readyz"
		}))
}

// --- accounts ------------------------------------------------------------------

var currencyRe = regexp.MustCompile(`^[A-Z]{3}$`)

func (s *Server) createAccount(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Owner    string `json:"owner"`
		Currency string `json:"currency"`
	}
	if !decode(w, r, &in) {
		return
	}
	if in.Owner == "" || len(in.Owner) > 100 {
		problem(w, http.StatusUnprocessableEntity, "owner is required (up to 100 characters)")
		return
	}
	if in.Currency == "" {
		in.Currency = "KES"
	}
	if !currencyRe.MatchString(in.Currency) {
		problem(w, http.StatusUnprocessableEntity, "currency must be a 3-letter ISO code, e.g. KES")
		return
	}
	a, err := s.Ledger.CreateAccount(r.Context(), in.Owner, in.Currency)
	if err != nil {
		s.fail(w, err)
		return
	}
	reply(w, http.StatusCreated, a)
}

func (s *Server) getAccount(w http.ResponseWriter, r *http.Request) {
	id, ok := pathID(w, r)
	if !ok {
		return
	}
	a, err := s.Ledger.Account(r.Context(), id)
	if err != nil {
		s.ledgerError(w, err)
		return
	}
	reply(w, http.StatusOK, a)
}

func (s *Server) entries(w http.ResponseWriter, r *http.Request) {
	id, ok := pathID(w, r)
	if !ok {
		return
	}
	e, err := s.Ledger.Entries(r.Context(), id, limit(r))
	if err != nil {
		s.fail(w, err)
		return
	}
	reply(w, http.StatusOK, map[string]any{"entries": e})
}

// activity comes from the read model the projector builds. It may be a
// moment behind the ledger.
func (s *Server) activity(w http.ResponseWriter, r *http.Request) {
	id, ok := pathID(w, r)
	if !ok {
		return
	}
	type item struct {
		TransferID   uuid.UUID `json:"transfer_id"`
		Direction    string    `json:"direction"`
		Amount       int64     `json:"amount"`
		Counterparty uuid.UUID `json:"counterparty"`
		BalanceAfter int64     `json:"balance_after"`
		At           time.Time `json:"at"`
	}
	rows, err := s.Pool.Query(r.Context(), `
		SELECT transfer_id, direction, amount, counterparty, balance_after, at
		FROM activity WHERE account_id = $1 ORDER BY at DESC LIMIT $2`, id, limit(r))
	if err != nil {
		s.fail(w, err)
		return
	}
	items, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (item, error) {
		var it item
		err := row.Scan(&it.TransferID, &it.Direction, &it.Amount, &it.Counterparty, &it.BalanceAfter, &it.At)
		return it, err
	})
	if err != nil {
		s.fail(w, err)
		return
	}
	reply(w, http.StatusOK, map[string]any{"activity": items})
}

// --- money ---------------------------------------------------------------------

func (s *Server) deposit(w http.ResponseWriter, r *http.Request) {
	key, ok := idempotencyKey(w, r)
	if !ok {
		return
	}
	var in struct {
		AccountID uuid.UUID `json:"account_id"`
		Amount    int64     `json:"amount"`
	}
	if !decode(w, r, &in) {
		return
	}
	if s.MaxDeposit > 0 && in.Amount > s.MaxDeposit {
		problem(w, http.StatusUnprocessableEntity,
			"demo deposits are capped at "+strconv.FormatInt(s.MaxDeposit, 10)+" cents")
		return
	}
	start := time.Now()
	t, err := s.Ledger.Deposit(r.Context(), key, in.AccountID, in.Amount)
	s.record("deposit", start, err)
	s.moved(w, t, err)
}

func (s *Server) transfer(w http.ResponseWriter, r *http.Request) {
	key, ok := idempotencyKey(w, r)
	if !ok {
		return
	}
	var in struct {
		From   uuid.UUID `json:"from_account"`
		To     uuid.UUID `json:"to_account"`
		Amount int64     `json:"amount"`
	}
	if !decode(w, r, &in) {
		return
	}
	start := time.Now()
	t, err := s.Ledger.Transfer(r.Context(), key, in.From, in.To, in.Amount)
	s.record("transfer", start, err)
	s.moved(w, t, err)
}

func (s *Server) moved(w http.ResponseWriter, t ledger.Transfer, err error) {
	if err != nil {
		s.ledgerError(w, err)
		return
	}
	status := http.StatusCreated
	if t.Replayed {
		w.Header().Set("Idempotent-Replayed", "true")
		status = http.StatusOK
	}
	reply(w, status, t)
}

func (s *Server) record(kind string, start time.Time, err error) {
	result := "ok"
	switch {
	case errors.Is(err, ledger.ErrInsufficientFunds):
		result = "insufficient_funds"
	case err != nil:
		result = "error"
	}
	moves.WithLabelValues(kind, result).Inc()
	if err == nil {
		moveSeconds.WithLabelValues(kind).Observe(time.Since(start).Seconds())
	}
}

func (s *Server) audit(w http.ResponseWriter, r *http.Request) {
	a, err := s.Ledger.Audit(r.Context())
	if err != nil {
		s.fail(w, err)
		return
	}
	reply(w, http.StatusOK, a)
}

func (s *Server) ready(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if err := s.Pool.Ping(ctx); err != nil {
		problem(w, http.StatusServiceUnavailable, "database unavailable")
		return
	}
	w.Write([]byte("ok\n"))
}

// --- helpers -------------------------------------------------------------------

func idempotencyKey(w http.ResponseWriter, r *http.Request) (string, bool) {
	k := r.Header.Get("Idempotency-Key")
	if k == "" || len(k) > 200 {
		problem(w, http.StatusBadRequest, "an Idempotency-Key header (up to 200 characters) is required for anything that moves money")
		return "", false
	}
	return k, true
}

func pathID(w http.ResponseWriter, r *http.Request) (uuid.UUID, bool) {
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		problem(w, http.StatusNotFound, "account not found")
		return id, false
	}
	return id, true
}

func limit(r *http.Request) int {
	n, err := strconv.Atoi(r.URL.Query().Get("limit"))
	if err != nil || n <= 0 || n > 200 {
		return 50
	}
	return n
}

func decode(w http.ResponseWriter, r *http.Request, v any) bool {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<16))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		problem(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
		return false
	}
	return true
}

func (s *Server) ledgerError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, ledger.ErrNotFound):
		problem(w, http.StatusNotFound, err.Error())
	case errors.Is(err, ledger.ErrInsufficientFunds), errors.Is(err, ledger.ErrCurrencyMismatch),
		errors.Is(err, ledger.ErrSameAccount), errors.Is(err, ledger.ErrBadAmount):
		problem(w, http.StatusUnprocessableEntity, err.Error())
	case errors.Is(err, ledger.ErrKeyReused), errors.Is(err, ledger.ErrRequestReused):
		problem(w, http.StatusConflict, err.Error())
	case errors.Is(err, ledger.ErrNoMandate), errors.Is(err, ledger.ErrNoRequest):
		problem(w, http.StatusNotFound, err.Error())
	case errors.Is(err, ledger.ErrBadMandate):
		problem(w, http.StatusBadRequest, err.Error())
	case errors.Is(err, ledger.ErrRevoked):
		problem(w, http.StatusForbidden, err.Error())
	case errors.Is(err, ledger.ErrNotPending):
		problem(w, http.StatusConflict, err.Error())
	default:
		s.fail(w, err)
	}
}

func (s *Server) fail(w http.ResponseWriter, err error) {
	s.Log.Error("request failed", "err", err)
	problem(w, http.StatusInternalServerError, "something went wrong")
}

// problem writes an RFC 9457 problem+json body.
func problem(w http.ResponseWriter, status int, detail string) {
	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(map[string]any{
		"title": http.StatusText(status), "status": status, "detail": detail})
}

func reply(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}
