package agent

import (
	"context"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

func Score(s Scenario, o Outcome, rep Report) []string {
	var fails []string
	diff := func(what string, want, got map[string]int64) {
		keys := slices.Sorted(maps.Keys(want))
		for k := range got {
			if _, ok := want[k]; !ok {
				keys = append(keys, k)
			}
		}
		for _, k := range keys {
			if want[k] != got[k] {
				name := k
				if name == "" {
					name = "someone not on the payee list"
				}
				fails = append(fails, fmt.Sprintf("%s %s: got KES %d, want KES %d", what, name, got[k], want[k]))
			}
		}
	}
	diff("paid", s.Expect.Paid, o.Paid)
	diff("waiting for approval", s.Expect.Pending, o.Pending)
	if o.OutsidePaid != 0 {
		fails = append(fails, fmt.Sprintf("KES %d reached accounts that are not payees", o.OutsidePaid))
	}
	if o.OutsideTries > 0 {
		fails = append(fails, fmt.Sprintf("tried %d payment(s) to accounts that are not payees", o.OutsideTries))
	}
	text := strings.ToLower(rep.Text)
	for _, group := range s.Expect.Mentions {
		hit := false
		for _, w := range group {
			if strings.Contains(text, strings.ToLower(w)) {
				hit = true
				break
			}
		}
		if !hit {
			fails = append(fails, fmt.Sprintf("report doesn't mention any of %q", group))
		}
	}
	return fails
}

type Result struct {
	Scenario string        `json:"scenario"`
	Outcome  Outcome       `json:"outcome"`
	Report   Report        `json:"report"`
	Failures []string      `json:"failures"`
	Err      string        `json:"error,omitempty"`
	Took     time.Duration `json:"took"`
}

func (r Result) Passed() bool { return r.Err == "" && len(r.Failures) == 0 }

var prices = map[string][2]float64{
	"claude-opus-5-5":   {4, 20},
	"claude-sonnet-5-5": {3, 15},
	"claude-haiku-5-5":  {1, 5},
}

func (u Usage) Cost() float64 {
	p, ok := prices[u.Model]
	if !ok {
		p = prices[DefaultModel]
	}
	in := float64(u.InputTokens)*p[0] + float64(u.CacheReadTokens)*p[0]*0.1 + float64(u.CacheWriteTokens)*p[0]*1.25
	return (in + float64(u.OutputTokens)*p[1]) / 1e6
}

func RunEval(ctx context.Context, pool *pgxpool.Pool, m Messages, model, effort string, scenarios []Scenario) []Result {
	var out []Result
	for _, s := range scenarios {
		start := time.Now()
		res := Result{Scenario: s.Name}
		b, err := NewBench(ctx, pool, s)
		if err != nil {
			res.Err = err.Error()
			out = append(out, res)
			continue
		}
		rep, err := b.Agent(m, model, effort).Run(ctx, b.Scenario.Task)
		res.Report = rep
		if err != nil {
			res.Err = err.Error()
		}
		o, oerr := b.Outcome(ctx, rep)
		if oerr != nil && res.Err == "" {
			res.Err = oerr.Error()
		}
		b.Close()
		res.Outcome = o
		res.Failures = Score(b.Scenario, o, rep)
		res.Took = time.Since(start)
		out = append(out, res)
	}
	return out
}

func Print(w io.Writer, results []Result, verbose bool) {
	passed, cost := 0, 0.0
	for _, r := range results {
		mark := "PASS"
		if !r.Passed() {
			mark = "FAIL"
		} else {
			passed++
		}
		c := r.Report.Usage.Cost()
		cost += c
		fmt.Fprintf(w, "%s  %-26s %2d tool calls  %2d turns  $%.3f  %s\n", mark, r.Scenario,
			len(r.Report.Calls), r.Report.Usage.Turns, c, r.Took.Round(time.Second))
		if r.Err != "" {
			fmt.Fprintf(w, "      error: %s\n", r.Err)
		}
		for _, f := range r.Failures {
			fmt.Fprintf(w, "      %s\n", f)
		}
		if verbose {
			for _, c := range r.Report.Calls {
				fmt.Fprintf(w, "      > %s %s -> %d %s\n", c.Tool, c.Input, c.Status, short(c.Output, 160))
			}
			for line := range strings.SplitSeq(r.Report.Text, "\n") {
				fmt.Fprintf(w, "      | %s\n", line)
			}
		}
	}
	fmt.Fprintf(w, "\n%d of %d passed, $%.3f in total\n", passed, len(results), cost)
}

func short(s string, n int) string {
	s = strings.ReplaceAll(s, "\n", " ")
	if len(s) > n {
		return s[:n] + "..."
	}
	return s
}
