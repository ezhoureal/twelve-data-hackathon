// Package daily evaluates live daily rules (ruling L3): once per market, after that market's
// daily candle has closed, it refreshes data through the credit-scheduled client (Background
// lane) and evaluates every daily rule in one cross-sectional pass with (prev, cur) = the last
// two closed bars, using the backtest helpers (D13). A new rule is evaluated right after its
// creation on the newest closed bar (Warmup lane), then by the passes.
// Firings and was_true changes are committed in one transaction (D3, L4).
package daily

import (
	"context"
	"time"

	"hackathon-backend/app/condition"
)

// Rule is a daily rule as the worker needs it.
type Rule struct {
	ID, UserID string
	Symbols    []string
	Cond       condition.Condition
	Deps       condition.Deps
}

// Key identifies a (rule, symbol) binding.
type Key struct{ RuleID, Symbol string }

// State is a binding's persisted edge state. FireSeq counts its firings; it is part of
// the alert backstop key (rule_id, symbol, fire_seq) (L4).
type State struct {
	WasTrue bool
	FireSeq int64
}

// RuleSource lists the daily rules and their binding states. A binding without a stored
// state is the zero State (not true, no firings yet). Implemented over the store
// (consumer-side; wired by the lead).
type RuleSource interface {
	DailyRules(ctx context.Context) ([]Rule, map[Key]State, error)
}

// Transition is a new binding state to persist.
type Transition struct {
	RuleID, Symbol string
	WasTrue        bool
	FireSeq        int64
	At             time.Time // the candle date, 00:00 UTC
}

// Alert is one firing. TriggeredAt is the candle date at 00:00 UTC.
type Alert struct {
	RuleID, UserID, Symbol string
	FireSeq                int64
	TriggeredAt            time.Time
	Values                 map[string]float64
}

// Sink persists one pass: every transition and alert in a single transaction, returning
// only after the commit is durable (or failed). Implemented over the store writer.
type Sink interface {
	Commit(ctx context.Context, ts []Transition, as []Alert) error
}

// Clock is the worker's time source, injectable for tests.
type Clock interface {
	Now() time.Time
	After(d time.Duration) <-chan time.Time
}

type realClock struct{}

func (realClock) Now() time.Time                         { return time.Now() }
func (realClock) After(d time.Duration) <-chan time.Time { return time.After(d) }
