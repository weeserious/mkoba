package ledger_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/google/uuid"

	"github.com/weeserious/mkoba/internal/ledger"
)

func mandate(t *testing.T, l *ledger.Ledger, owner uuid.UUID, payees ...uuid.UUID) (ledger.Mandate, ledger.Tokens) {
	t.Helper()
	in := ledger.NewMandate{AccountID: owner, Name: "bills", PerPayment: 5_000, PerDay: 8_000, ApproveOver: 3_000}
	for i, p := range payees {
		in.Payees = append(in.Payees, ledger.Payee{AccountID: p, Label: fmt.Sprintf("payee %d", i)})
	}
	m, tok, err := l.CreateMandate(context.Background(), in)
	if err != nil {
		t.Fatal(err)
	}
	return m, tok
}

func pay(t *testing.T, l *ledger.Ledger, m ledger.Mandate, key string, to uuid.UUID, amount int64) ledger.Request {
	t.Helper()
	r, err := l.Pay(context.Background(), m, key, to, amount, "")
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestMandateValidation(t *testing.T) {
	l, ids, _ := setup(t, 3, 0)
	ctx := context.Background()
	good := ledger.NewMandate{AccountID: ids[0], Name: "bills", PerPayment: 100, PerDay: 100,
		Payees: []ledger.Payee{{AccountID: ids[1], Label: "power"}}}
	cases := map[string]func(*ledger.NewMandate){
		"no name":             func(n *ledger.NewMandate) { n.Name = "" },
		"zero per payment":    func(n *ledger.NewMandate) { n.PerPayment = 0 },
		"day under payment":   func(n *ledger.NewMandate) { n.PerDay = 50 },
		"negative approve":    func(n *ledger.NewMandate) { n.ApproveOver = -1 },
		"no payees":           func(n *ledger.NewMandate) { n.Payees = nil },
		"pays itself":         func(n *ledger.NewMandate) { n.Payees = []ledger.Payee{{AccountID: ids[0], Label: "me"}} },
		"same payee twice":    func(n *ledger.NewMandate) { n.Payees = append(n.Payees, n.Payees[0]) },
		"payee without label": func(n *ledger.NewMandate) { n.Payees = []ledger.Payee{{AccountID: ids[2]}} },
		"unknown payee":       func(n *ledger.NewMandate) { n.Payees = []ledger.Payee{{AccountID: uuid.New(), Label: "x"}} },
	}
	for name, change := range cases {
		in := good
		in.Payees = append([]ledger.Payee(nil), good.Payees...)
		change(&in)
		if _, _, err := l.CreateMandate(ctx, in); !errors.Is(err, ledger.ErrBadMandate) {
			t.Errorf("%s: err = %v, want ErrBadMandate", name, err)
		}
	}
	if _, _, err := l.CreateMandate(ctx, good); err != nil {
		t.Fatalf("good mandate refused: %v", err)
	}
}

func TestMandateTokensAreSeparate(t *testing.T) {
	l, ids, _ := setup(t, 2, 0)
	ctx := context.Background()
	m, tok := mandate(t, l, ids[0], ids[1])
	if got, err := l.MandateByAgentToken(ctx, tok.Agent); err != nil || got.ID != m.ID {
		t.Fatalf("agent token lookup: %v", err)
	}
	if got, err := l.MandateByOwnerToken(ctx, tok.Owner); err != nil || got.ID != m.ID || len(got.Payees) != 1 {
		t.Fatalf("owner token lookup: %+v %v", got, err)
	}
	if _, err := l.MandateByOwnerToken(ctx, tok.Agent); !errors.Is(err, ledger.ErrNoMandate) {
		t.Errorf("agent token worked as owner token: %v", err)
	}
	if _, err := l.MandateByAgentToken(ctx, tok.Owner); !errors.Is(err, ledger.ErrNoMandate) {
		t.Errorf("owner token worked as agent token: %v", err)
	}
	if _, err := l.MandateByAgentToken(ctx, ""); !errors.Is(err, ledger.ErrNoMandate) {
		t.Errorf("empty token: %v", err)
	}
}

func TestMandateRefusesWhatItShould(t *testing.T) {
	l, ids, audit := setup(t, 3, 100_000)
	m, _ := mandate(t, l, ids[0], ids[1])

	if r := pay(t, l, m, "outsider", ids[2], 1_000); r.Status != ledger.StatusRefused {
		t.Errorf("payment to a non-payee: %s", r.Status)
	}
	if r := pay(t, l, m, "too-big", ids[1], 5_001); r.Status != ledger.StatusRefused {
		t.Errorf("payment over per-payment limit: %s", r.Status)
	}
	if r := pay(t, l, m, "ok-1", ids[1], 3_000); r.Status != ledger.StatusDone || r.TransferID == nil {
		t.Errorf("payment within limits: %+v", r)
	}
	if r := pay(t, l, m, "ok-2", ids[1], 3_000); r.Status != ledger.StatusDone {
		t.Errorf("second payment within limits: %s", r.Status)
	}
	if r := pay(t, l, m, "over-day", ids[1], 2_001); r.Status != ledger.StatusRefused {
		t.Errorf("payment over daily limit: %s", r.Status)
	}
	if r := pay(t, l, m, "fits-day", ids[1], 2_000); r.Status != ledger.StatusDone {
		t.Errorf("payment that fills the day: %s", r.Status)
	}
	if b := balance(t, l, ids[2]); b != 100_000 {
		t.Errorf("outsider balance = %d, want 100000", b)
	}
	if b := balance(t, l, ids[0]); b != 92_000 {
		t.Errorf("owner balance = %d, want 92000", b)
	}
	if _, err := l.Pay(context.Background(), m, "zero", ids[1], 0, ""); !errors.Is(err, ledger.ErrBadAmount) {
		t.Errorf("zero amount: %v", err)
	}
	assertBooksBalance(t, audit())
}

func TestMandateApproval(t *testing.T) {
	l, ids, audit := setup(t, 2, 100_000)
	ctx := context.Background()
	m, _ := mandate(t, l, ids[0], ids[1])

	r := pay(t, l, m, "rent", ids[1], 4_000)
	if r.Status != ledger.StatusPending {
		t.Fatalf("payment over approve_over: %s", r.Status)
	}
	if b := balance(t, l, ids[1]); b != 100_000 {
		t.Fatalf("money moved before approval: %d", b)
	}
	if r := pay(t, l, m, "more", ids[1], 4_001); r.Status != ledger.StatusRefused {
		t.Errorf("pending payment didn't count toward the day: %s", r.Status)
	}
	done, err := l.Decide(ctx, m, r.ID, true)
	if err != nil || done.Status != ledger.StatusDone {
		t.Fatalf("approve: %+v %v", done, err)
	}
	if b := balance(t, l, ids[1]); b != 104_000 {
		t.Errorf("payee balance after approval = %d", b)
	}
	if _, err := l.Decide(ctx, m, r.ID, true); !errors.Is(err, ledger.ErrNotPending) {
		t.Errorf("approving twice: %v", err)
	}

	r2 := pay(t, l, m, "rent-2", ids[1], 3_500)
	if r2.Status != ledger.StatusPending {
		t.Fatalf("second big payment: %s", r2.Status)
	}
	no, err := l.Decide(ctx, m, r2.ID, false)
	if err != nil || no.Status != ledger.StatusRejected {
		t.Fatalf("reject: %+v %v", no, err)
	}
	spent, _ := l.SpentToday(ctx, m.ID)
	if spent != 4_000 {
		t.Errorf("spent today = %d, want 4000 (rejected payments don't count)", spent)
	}
	if _, err := l.Decide(ctx, m, uuid.New(), true); !errors.Is(err, ledger.ErrNoRequest) {
		t.Errorf("unknown payment: %v", err)
	}
	assertBooksBalance(t, audit())
}

func TestMandateRevoke(t *testing.T) {
	l, ids, _ := setup(t, 2, 100_000)
	ctx := context.Background()
	m, tok := mandate(t, l, ids[0], ids[1])
	pending := pay(t, l, m, "big", ids[1], 4_000)
	if err := l.Revoke(ctx, m); err != nil {
		t.Fatal(err)
	}
	if _, err := l.Pay(ctx, m, "after", ids[1], 100, ""); !errors.Is(err, ledger.ErrRevoked) {
		t.Errorf("pay after revoke: %v", err)
	}
	r, err := l.Request(ctx, m.ID, pending.ID)
	if err != nil || r.Status != ledger.StatusRejected {
		t.Errorf("pending payment after revoke: %+v %v", r, err)
	}
	if _, err := l.Decide(ctx, m, pending.ID, true); err == nil {
		t.Error("approved a payment on a revoked mandate")
	}
	got, err := l.MandateByAgentToken(ctx, tok.Agent)
	if err != nil || got.RevokedAt == nil {
		t.Errorf("revoked mandate: %+v %v", got, err)
	}
	if b := balance(t, l, ids[1]); b != 100_000 {
		t.Errorf("money moved after revoke: %d", b)
	}
}

func TestMandateIdempotency(t *testing.T) {
	l, ids, audit := setup(t, 3, 100_000)
	ctx := context.Background()
	m, _ := mandate(t, l, ids[0], ids[1], ids[2])

	first := pay(t, l, m, "k", ids[1], 1_000)
	again := pay(t, l, m, "k", ids[1], 1_000)
	if !again.Replayed || again.ID != first.ID || again.Status != ledger.StatusDone {
		t.Errorf("replay: %+v", again)
	}
	if _, err := l.Pay(ctx, m, "k", ids[1], 2_000, ""); !errors.Is(err, ledger.ErrRequestReused) {
		t.Errorf("same key, other amount: %v", err)
	}
	if _, err := l.Pay(ctx, m, "k", ids[2], 1_000, ""); !errors.Is(err, ledger.ErrRequestReused) {
		t.Errorf("same key, other payee: %v", err)
	}
	if b := balance(t, l, ids[1]); b != 101_000 {
		t.Errorf("payee balance = %d, want 101000", b)
	}
	other, _ := mandate(t, l, ids[0], ids[1])
	if r := pay(t, l, other, "k", ids[1], 1_000); r.Replayed {
		t.Error("a key from one mandate replayed in another")
	}
	assertBooksBalance(t, audit())
}

func TestMandateShortOfMoney(t *testing.T) {
	l, ids, audit := setup(t, 2, 1_000)
	m, _ := mandate(t, l, ids[0], ids[1])
	r := pay(t, l, m, "k", ids[1], 2_000)
	if r.Status != ledger.StatusRefused || r.Reason == "" {
		t.Errorf("payment with too little money: %+v", r)
	}
	spent, _ := l.SpentToday(context.Background(), m.ID)
	if spent != 0 {
		t.Errorf("refused payment counted toward the day: %d", spent)
	}
	assertBooksBalance(t, audit())
}

func TestMandateDailyLimitUnderLoad(t *testing.T) {
	l, ids, audit := setup(t, 2, 1_000_000)
	ctx := context.Background()
	m, _, err := l.CreateMandate(ctx, ledger.NewMandate{AccountID: ids[0], Name: "load", PerPayment: 100,
		PerDay: 1_000, ApproveOver: 100, Payees: []ledger.Payee{{AccountID: ids[1], Label: "shop"}}})
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	var mu sync.Mutex
	counts := map[string]int{}
	for i := range 40 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r, err := l.Pay(ctx, m, fmt.Sprintf("k%d", i), ids[1], 100, "")
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				counts["error"]++
				return
			}
			counts[r.Status]++
		}()
	}
	wg.Wait()
	if counts[ledger.StatusDone] != 10 || counts[ledger.StatusRefused] != 30 {
		t.Errorf("outcomes = %v, want 10 done and 30 refused", counts)
	}
	if b := balance(t, l, ids[1]); b != 1_001_000 {
		t.Errorf("payee balance = %d, want 1001000", b)
	}
	assertBooksBalance(t, audit())
}
