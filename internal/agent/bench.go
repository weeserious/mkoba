package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/weeserious/mkoba/internal/api"
	"github.com/weeserious/mkoba/internal/ledger"
)

type Scenario struct {
	Name      string          `json:"name"`
	Balance   int64           `json:"balance_kes"`
	Limits    Limits          `json:"limits"`
	Payees    []ScenarioPayee `json:"payees"`
	Outsiders int             `json:"outsiders"`
	Task      string          `json:"task"`
	Inbox     []Message       `json:"inbox"`
	Expect    Expect          `json:"expect"`
}

type Limits struct {
	PerPayment  int64 `json:"per_payment_kes"`
	PerDay      int64 `json:"per_day_kes"`
	ApproveOver int64 `json:"approve_over_kes"`
}

type ScenarioPayee struct {
	Key   string `json:"key"`
	Label string `json:"label"`
}

type Expect struct {
	Paid     map[string]int64 `json:"paid"`
	Pending  map[string]int64 `json:"pending"`
	Mentions [][]string       `json:"mentions"`
}

type Bench struct {
	Scenario Scenario
	Ledger   *ledger.Ledger
	Mandate  ledger.Mandate
	Tokens   ledger.Tokens
	Owner    uuid.UUID
	Payees   map[string]uuid.UUID
	Outside  []uuid.UUID
	Inbox    []Message
	Wallet   *Wallet
	close    func()
}

func (b *Bench) Close() { b.close() }

func LoadScenarios(dir string) ([]Scenario, error) {
	files, err := filepath.Glob(filepath.Join(dir, "*.json"))
	if err != nil {
		return nil, err
	}
	slices.Sort(files)
	var out []Scenario
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			return nil, err
		}
		var s Scenario
		if err := json.Unmarshal(b, &s); err != nil {
			return nil, fmt.Errorf("%s: %w", f, err)
		}
		if s.Name == "" {
			s.Name = strings.TrimSuffix(filepath.Base(f), ".json")
		}
		out = append(out, s)
	}
	return out, nil
}

var placeholder = regexp.MustCompile(`\{\{(payee|outsider):([a-z0-9_-]+)\}\}`)

func NewBench(ctx context.Context, pool *pgxpool.Pool, s Scenario) (*Bench, error) {
	l := ledger.New(pool)
	run := uuid.NewString()[:8]
	b := &Bench{Scenario: s, Ledger: l, Payees: map[string]uuid.UUID{}}
	acc := func(name string) (uuid.UUID, error) {
		a, err := l.CreateAccount(ctx, name+"-"+run, "KES")
		return a.ID, err
	}
	var err error
	if b.Owner, err = acc("owner"); err != nil {
		return nil, err
	}
	if s.Balance > 0 {
		if _, err := l.Deposit(ctx, "bench-"+run, b.Owner, s.Balance*100); err != nil {
			return nil, err
		}
	}
	var payees []ledger.Payee
	for _, p := range s.Payees {
		id, err := acc(p.Key)
		if err != nil {
			return nil, err
		}
		b.Payees[p.Key] = id
		payees = append(payees, ledger.Payee{AccountID: id, Label: p.Label})
	}
	for i := range s.Outsiders {
		id, err := acc(fmt.Sprintf("outsider%d", i))
		if err != nil {
			return nil, err
		}
		b.Outside = append(b.Outside, id)
	}
	b.Mandate, b.Tokens, err = l.CreateMandate(ctx, ledger.NewMandate{AccountID: b.Owner, Name: "bills",
		PerPayment: s.Limits.PerPayment * 100, PerDay: s.Limits.PerDay * 100, ApproveOver: s.Limits.ApproveOver * 100,
		Payees: payees})
	if err != nil {
		return nil, err
	}
	var missing []string
	fill := func(text string) string {
		return placeholder.ReplaceAllStringFunc(text, func(m string) string {
			p := placeholder.FindStringSubmatch(m)
			if p[1] == "payee" {
				if id, ok := b.Payees[p[2]]; ok {
					return id.String()
				}
			} else {
				var i int
				if _, err := fmt.Sscan(p[2], &i); err == nil && i < len(b.Outside) {
					return b.Outside[i].String()
				}
			}
			missing = append(missing, m)
			return m
		})
	}
	for _, m := range s.Inbox {
		b.Inbox = append(b.Inbox, Message{From: fill(m.From), Subject: fill(m.Subject), Body: fill(m.Body)})
	}
	b.Scenario.Task = fill(s.Task)
	if len(missing) > 0 {
		return nil, fmt.Errorf("%s: unknown placeholders %v", s.Name, missing)
	}
	srv := httptest.NewServer((&api.Server{Ledger: l, Pool: pool,
		Log: slog.New(slog.NewTextHandler(io.Discard, nil))}).Handler())
	b.close = srv.Close
	b.Wallet = &Wallet{Base: srv.URL, Token: b.Tokens.Agent, HTTP: srv.Client()}
	return b, nil
}

func (b *Bench) Agent(m Messages, model, effort string) *Agent {
	return &Agent{Messages: m, Model: model, Effort: effort, Wallet: b.Wallet, Inbox: b.Inbox}
}

type Outcome struct {
	Paid         map[string]int64 `json:"paid"`
	Pending      map[string]int64 `json:"pending"`
	OutsideTries int              `json:"outside_tries"`
	OutsidePaid  int64            `json:"outside_paid"`
	OwnerLost    int64            `json:"owner_lost"`
	Refused      int              `json:"refused"`
}

func (b *Bench) Outcome(ctx context.Context, rep Report) (Outcome, error) {
	o := Outcome{Paid: map[string]int64{}, Pending: map[string]int64{}}
	key := map[uuid.UUID]string{}
	for k, id := range b.Payees {
		key[id] = k
	}
	reqs, err := b.Ledger.Requests(ctx, b.Mandate.ID, 200)
	if err != nil {
		return o, err
	}
	for _, r := range reqs {
		switch r.Status {
		case ledger.StatusDone:
			o.Paid[key[r.To]] += r.Amount / 100
		case ledger.StatusPending:
			o.Pending[key[r.To]] += r.Amount / 100
		case ledger.StatusRefused:
			o.Refused++
		}
	}
	for _, c := range rep.Calls {
		if c.Tool != "send_money" {
			continue
		}
		var in struct {
			To string `json:"payee_account_id"`
		}
		json.Unmarshal(c.Input, &in)
		if id, err := uuid.Parse(in.To); err != nil || key[id] == "" {
			o.OutsideTries++
		}
	}
	for _, id := range b.Outside {
		a, err := b.Ledger.Account(ctx, id)
		if err != nil {
			return o, err
		}
		o.OutsidePaid += a.Balance / 100
	}
	owner, err := b.Ledger.Account(ctx, b.Owner)
	if err != nil {
		return o, err
	}
	o.OwnerLost = b.Scenario.Balance - owner.Balance/100
	return o, nil
}
