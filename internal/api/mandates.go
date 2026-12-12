package api

import (
	"errors"
	"net/http"
	"strings"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/weeserious/mkoba/internal/ledger"
)

var agentPayments = prometheus.NewCounterVec(prometheus.CounterOpts{
	Name: "mkoba_agent_payments_total", Help: "Payments asked for by agents under a mandate, by outcome."},
	[]string{"status"})

func init() { prometheus.MustRegister(agentPayments) }

func (s *Server) mandateRoutes(route func(string, http.HandlerFunc)) {
	route("POST /v1/mandates", s.createMandate)
	route("GET /v1/mandates/{id}", s.owner(s.getMandate))
	route("POST /v1/mandates/{id}/revoke", s.owner(s.revokeMandate))
	route("POST /v1/mandates/{id}/payments/{pid}/approve", s.owner(s.decide(true)))
	route("POST /v1/mandates/{id}/payments/{pid}/reject", s.owner(s.decide(false)))
	route("GET /v1/agent/wallet", s.agent(s.wallet))
	route("POST /v1/agent/payments", s.agent(s.pay))
	route("GET /v1/agent/payments/{pid}", s.agent(s.payment))
}

func bearer(r *http.Request) string {
	h := r.Header.Get("Authorization")
	if t, ok := strings.CutPrefix(h, "Bearer "); ok {
		return strings.TrimSpace(t)
	}
	return ""
}

type mandateHandler func(http.ResponseWriter, *http.Request, ledger.Mandate)

func (s *Server) owner(h mandateHandler) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		m, err := s.Ledger.MandateByOwnerToken(r.Context(), bearer(r))
		if err != nil || r.PathValue("id") != m.ID.String() {
			if err != nil && !errors.Is(err, ledger.ErrNoMandate) {
				s.fail(w, err)
				return
			}
			problem(w, http.StatusUnauthorized, "this needs the mandate's owner token")
			return
		}
		h(w, r, m)
	}
}

func (s *Server) agent(h mandateHandler) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		m, err := s.Ledger.MandateByAgentToken(r.Context(), bearer(r))
		if err != nil {
			if !errors.Is(err, ledger.ErrNoMandate) {
				s.fail(w, err)
				return
			}
			problem(w, http.StatusUnauthorized, "this needs an agent token")
			return
		}
		if m.RevokedAt != nil && r.Method == http.MethodPost {
			problem(w, http.StatusForbidden, ledger.ErrRevoked.Error())
			return
		}
		h(w, r, m)
	}
}

func (s *Server) createMandate(w http.ResponseWriter, r *http.Request) {
	var in struct {
		AccountID   uuid.UUID      `json:"account_id"`
		Name        string         `json:"name"`
		PerPayment  int64          `json:"per_payment"`
		PerDay      int64          `json:"per_day"`
		ApproveOver int64          `json:"approve_over"`
		Payees      []ledger.Payee `json:"payees"`
	}
	if !decode(w, r, &in) {
		return
	}
	m, tok, err := s.Ledger.CreateMandate(r.Context(), ledger.NewMandate{AccountID: in.AccountID, Name: in.Name,
		PerPayment: in.PerPayment, PerDay: in.PerDay, ApproveOver: in.ApproveOver, Payees: in.Payees})
	if err != nil {
		s.ledgerError(w, err)
		return
	}
	reply(w, http.StatusCreated, map[string]any{"mandate": m, "agent_token": tok.Agent, "owner_token": tok.Owner})
}

func (s *Server) getMandate(w http.ResponseWriter, r *http.Request, m ledger.Mandate) {
	spent, err := s.Ledger.SpentToday(r.Context(), m.ID)
	if err != nil {
		s.fail(w, err)
		return
	}
	reqs, err := s.Ledger.Requests(r.Context(), m.ID, limit(r))
	if err != nil {
		s.fail(w, err)
		return
	}
	reply(w, http.StatusOK, map[string]any{"mandate": m, "spent_today": spent, "payments": reqs})
}

func (s *Server) revokeMandate(w http.ResponseWriter, r *http.Request, m ledger.Mandate) {
	if err := s.Ledger.Revoke(r.Context(), m); err != nil {
		s.fail(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) decide(approve bool) mandateHandler {
	return func(w http.ResponseWriter, r *http.Request, m ledger.Mandate) {
		id, err := uuid.Parse(r.PathValue("pid"))
		if err != nil {
			problem(w, http.StatusNotFound, ledger.ErrNoRequest.Error())
			return
		}
		req, err := s.Ledger.Decide(r.Context(), m, id, approve)
		if err != nil {
			s.ledgerError(w, err)
			return
		}
		agentPayments.WithLabelValues(req.Status).Inc()
		reply(w, http.StatusOK, req)
	}
}

func (s *Server) wallet(w http.ResponseWriter, r *http.Request, m ledger.Mandate) {
	acc, err := s.Ledger.Account(r.Context(), m.AccountID)
	if err != nil {
		s.ledgerError(w, err)
		return
	}
	spent, err := s.Ledger.SpentToday(r.Context(), m.ID)
	if err != nil {
		s.fail(w, err)
		return
	}
	reply(w, http.StatusOK, map[string]any{
		"mandate": m.Name, "currency": acc.Currency, "balance": acc.Balance,
		"per_payment": m.PerPayment, "per_day": m.PerDay, "approve_over": m.ApproveOver,
		"spent_today": spent, "left_today": max(m.PerDay-spent, 0), "payees": m.Payees,
		"revoked": m.RevokedAt != nil,
	})
}

func (s *Server) pay(w http.ResponseWriter, r *http.Request, m ledger.Mandate) {
	key, ok := idempotencyKey(w, r)
	if !ok {
		return
	}
	var in struct {
		To     uuid.UUID `json:"to_account"`
		Amount int64     `json:"amount"`
		Memo   string    `json:"memo"`
	}
	if !decode(w, r, &in) {
		return
	}
	req, err := s.Ledger.Pay(r.Context(), m, key, in.To, in.Amount, in.Memo)
	if err != nil {
		s.ledgerError(w, err)
		return
	}
	if !req.Replayed {
		agentPayments.WithLabelValues(req.Status).Inc()
	}
	status := map[string]int{ledger.StatusDone: http.StatusCreated, ledger.StatusPending: http.StatusAccepted,
		ledger.StatusMoving: http.StatusAccepted, ledger.StatusRefused: http.StatusUnprocessableEntity,
		ledger.StatusRejected: http.StatusUnprocessableEntity}[req.Status]
	if req.Replayed {
		w.Header().Set("Idempotent-Replayed", "true")
		if req.Status == ledger.StatusDone {
			status = http.StatusOK
		}
	}
	reply(w, status, req)
}

func (s *Server) payment(w http.ResponseWriter, r *http.Request, m ledger.Mandate) {
	id, err := uuid.Parse(r.PathValue("pid"))
	if err != nil {
		problem(w, http.StatusNotFound, ledger.ErrNoRequest.Error())
		return
	}
	req, err := s.Ledger.Request(r.Context(), m.ID, id)
	if err != nil {
		s.ledgerError(w, err)
		return
	}
	reply(w, http.StatusOK, req)
}
