// Package bootstrap wires the modules together. Each adapter here satisfies a
// consumer-side interface declared by one module over another module's concrete API,
// so the modules themselves never import each other's internals.
package bootstrap

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"hackathon-backend/app/backtest"
	"hackathon-backend/app/condition"
	"hackathon-backend/app/daily"
	"hackathon-backend/app/engine"
	"hackathon-backend/app/marketdata"
	"hackathon-backend/app/news"
	"hackathon-backend/app/rule"
	"hackathon-backend/internal/store"
)

const evalPrefix = "EVAL:"

// validator implements rule.Validator over condition.Parse (rulings L1, L2).
type validator struct{}

func (validator) Validate(raw json.RawMessage, symbols []string) (rule.RuleMeta, error) {
	_, deps, err := condition.Parse(raw)
	if err != nil {
		return rule.RuleMeta{}, err
	}
	if deps.Daily() {
		for i, s := range symbols {
			if strings.HasPrefix(s, evalPrefix) {
				return rule.RuleMeta{}, fmt.Errorf("symbols[%d]: %q is an EVAL: symbol, which has no daily data; daily rules (1day indicators or field operands) need a real symbol such as AAPL or EUR/USD", i, s)
			}
		}
	}
	if deps.News() {
		for i, s := range symbols {
			if strings.HasPrefix(s, evalPrefix) {
				return rule.RuleMeta{}, fmt.Errorf("symbols[%d]: %q is an EVAL: symbol, which has no press releases; news rules need a real symbol such as AAPL", i, s)
			}
		}
	}
	return rule.RuleMeta{Kind: deps.Kind()}, nil
}

// backtestRules implements backtest.RuleGetter over the rule repository.
type backtestRules struct{ repo *rule.Repository }

func (b backtestRules) BacktestRule(ctx context.Context, userID, ruleID string) (backtest.Rule, error) {
	r, err := b.repo.Get(ctx, ruleID)
	if errors.Is(err, rule.ErrNotFound) || (err == nil && r.UserID != userID) {
		return backtest.Rule{}, backtest.ErrRuleNotFound
	}
	if err != nil {
		return backtest.Rule{}, err
	}
	cond, deps, err := condition.Parse(r.Condition)
	if err != nil {
		return backtest.Rule{}, err
	}
	return backtest.Rule{Symbols: r.Symbols, Cond: cond, Deps: deps}, nil
}

// dailyRules implements daily.RuleSource over the store.
type dailyRules struct {
	repo *rule.Repository
	st   *store.Store
}

func (d dailyRules) DailyRules(ctx context.Context) ([]daily.Rule, map[daily.Key]daily.State, error) {
	all, err := d.repo.All(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("list rules: %w", err)
	}
	var out []daily.Rule
	for _, r := range all {
		cond, deps, err := condition.Parse(r.Condition)
		if err != nil || !deps.Daily() {
			continue // stored rules were validated on create; skip anything the parser now rejects
		}
		out = append(out, daily.Rule{ID: r.ID, UserID: r.UserID, Symbols: r.Symbols, Cond: cond, Deps: deps})
	}
	states, err := d.st.LoadRuleStates(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("load rule states: %w", err)
	}
	m := make(map[daily.Key]daily.State, len(states))
	for _, s := range states {
		m[daily.Key{RuleID: s.RuleID, Symbol: s.Symbol}] = daily.State{WasTrue: s.WasTrue, FireSeq: s.FireSeq}
	}
	return out, m, nil
}

// dailySink implements daily.Sink: one WriteOp, committed before returning (D3).
type dailySink struct{ w *store.Writer }

func (d dailySink) Commit(ctx context.Context, ts []daily.Transition, as []daily.Alert) error {
	op := store.WriteOp{}
	for _, t := range ts {
		op.Transitions = append(op.Transitions, store.StateTransition{RuleID: t.RuleID, Symbol: t.Symbol, WasTrue: t.WasTrue, At: t.At})
	}
	for _, a := range as {
		vals, err := json.Marshal(a.Values)
		if err != nil {
			return fmt.Errorf("encode values: %w", err)
		}
		op.Alerts = append(op.Alerts, store.Alert{RuleID: a.RuleID, UserID: a.UserID, Symbol: a.Symbol, TriggeredAt: a.TriggeredAt, Values: vals})
	}
	if len(op.Transitions) == 0 && len(op.Alerts) == 0 {
		return nil
	}
	return d.w.SubmitWait(ctx, op)
}

// cacheStore implements marketdata.CacheStore over the writer (WriteOp.Cache).
type cacheStore struct{ w *store.Writer }

func (c cacheStore) SaveCache(ctx context.Context, e marketdata.CacheEntry) error {
	return c.w.Submit(ctx, store.WriteOp{Cache: []store.CacheRow{{
		Endpoint: e.Endpoint, Symbol: e.Symbol, Params: e.Params, FetchedAt: e.FetchedAt, Body: e.Body,
	}}})
}

// ruleRouter implements rule.Engine by routing news rules to news.Worker, daily rules to
// daily.Worker and all other rules to engine.Engine (rulings L3, L5).
type ruleRouter struct {
	eng   *engine.Engine
	news  *news.Worker
	daily *daily.Worker
}

func (rr ruleRouter) AddRule(ctx context.Context, r rule.Rule) error {
	cond, deps, err := condition.Parse(r.Condition)
	switch {
	case err != nil:
		return err
	case deps.News():
		return rr.news.AddRule(ctx, r)
	case deps.Daily():
		rr.daily.AddRule(daily.Rule{ID: r.ID, UserID: r.UserID, Symbols: r.Symbols, Cond: cond, Deps: deps})
		return nil
	}
	return rr.eng.AddRule(ctx, r)
}

func (rr ruleRouter) RemoveRule(ctx context.Context, ruleID string) error {
	if err := rr.news.RemoveRule(ctx, ruleID); err != nil {
		return err
	}
	rr.daily.RemoveRule(ruleID)
	return rr.eng.RemoveRule(ctx, ruleID)
}
