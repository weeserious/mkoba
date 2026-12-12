package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"

	"github.com/weeserious/mkoba/internal/agent"
	"github.com/weeserious/mkoba/internal/db"
)

func runAgent(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("agent", flag.ExitOnError)
	base := fs.String("api", env("MKOBA_API", "http://localhost:8080"), "mkoba API address")
	inbox := fs.String("inbox", "", "JSON file with the inbox: [{from, subject, body}]")
	task := fs.String("task", "Pay this month's bills from my inbox.", "what to ask the agent")
	model := fs.String("model", agent.DefaultModel, "Claude model")
	effort := fs.String("effort", "medium", "low, medium, high or max")
	fs.Parse(args)
	token := os.Getenv("MKOBA_AGENT_TOKEN")
	if token == "" {
		return errors.New("set MKOBA_AGENT_TOKEN to the mandate's agent token")
	}
	a := &agent.Agent{Messages: agent.NewClient(), Model: *model, Effort: *effort,
		Wallet: &agent.Wallet{Base: *base, Token: token}}
	if *inbox != "" {
		b, err := os.ReadFile(*inbox)
		if err != nil {
			return err
		}
		if err := json.Unmarshal(b, &a.Inbox); err != nil {
			return fmt.Errorf("%s: %w", *inbox, err)
		}
	}
	rep, err := a.Run(ctx, *task)
	for _, c := range rep.Calls {
		fmt.Fprintf(os.Stderr, "> %s %s -> %d\n", c.Tool, c.Input, c.Status)
	}
	if rep.Text != "" {
		fmt.Println(rep.Text)
	}
	fmt.Fprintf(os.Stderr, "\n%d turns, %d in / %d out tokens, $%.3f\n", rep.Usage.Turns,
		rep.Usage.InputTokens+rep.Usage.CacheReadTokens+rep.Usage.CacheWriteTokens, rep.Usage.OutputTokens, rep.Usage.Cost())
	return err
}

func runAgentEval(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("agent-eval", flag.ExitOnError)
	dir := fs.String("scenarios", "internal/agent/testdata/scenarios", "folder of scenario JSON files")
	model := fs.String("model", agent.DefaultModel, "Claude model")
	effort := fs.String("effort", "medium", "low, medium, high or max")
	only := fs.String("only", "", "run only scenarios whose name contains this")
	verbose := fs.Bool("v", false, "show every tool call and the report")
	asJSON := fs.Bool("json", false, "print results as JSON")
	fs.Parse(args)

	scenarios, err := agent.LoadScenarios(*dir)
	if err != nil {
		return err
	}
	var picked []agent.Scenario
	for _, s := range scenarios {
		if strings.Contains(s.Name, *only) {
			picked = append(picked, s)
		}
	}
	if len(picked) == 0 {
		return errors.New("no scenarios to run")
	}
	pool, err := db.Open(ctx, env("DATABASE_URL", "postgres://mkoba:mkoba@localhost:5432/mkoba"))
	if err != nil {
		return err
	}
	defer pool.Close()
	if _, err := db.Migrate(ctx, pool); err != nil {
		return err
	}
	fmt.Fprintf(os.Stderr, "%d scenarios on %s, effort %s\n\n", len(picked), *model, *effort)
	results := agent.RunEval(ctx, pool, agent.NewClient(), *model, *effort, picked)
	if *asJSON {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(results)
	}
	agent.Print(os.Stdout, results, *verbose)
	for _, r := range results {
		if !r.Passed() {
			return errors.New("some scenarios failed")
		}
	}
	return nil
}
