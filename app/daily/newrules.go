package daily

import (
	"context"
	"errors"
	"sync"
	"time"

	"hackathon-backend/app/backtest"
	"hackathon-backend/app/marketdata"
)

// maxNewTries is how often a new rule's symbol is tried when its candles fail to load. After
// that it waits for its market's next pass.
const maxNewTries = 5

// newRules holds the rules waiting for their first evaluation. It is shared between the callers
// of AddRule/RemoveRule and the worker goroutine.
type newRules struct {
	mu      sync.Mutex
	queue   []newRule
	retry   []newRule // symbols whose candles failed to load, due at retryAt
	retryAt time.Time
	// removed marks deleted rules until a pass no longer lists them, so that an evaluation already
	// under way does not write for them.
	removed map[string]bool
	wake    chan struct{}
}

type newRule struct {
	rule    *Rule
	symbols []string // still to evaluate
	tries   int
}

// AddRule evaluates a new daily rule on the newest closed bar of each symbol as soon as the
// worker is free: it fires if it is already true (or crossed on that bar). It does not block. A
// rule lost to a crash before its evaluation is covered by the catch-up pass at start.
func (w *Worker) AddRule(r Rule) {
	w.new.mu.Lock()
	w.new.queue = append(w.new.queue, newRule{rule: &r, symbols: r.Symbols})
	w.new.mu.Unlock()
	select {
	case w.new.wake <- struct{}{}:
	default:
	}
}

// RemoveRule stops evaluating a rule. Everything written for it is committed when this returns.
func (w *Worker) RemoveRule(ruleID string) {
	w.new.mu.Lock()
	defer w.new.mu.Unlock()
	w.new.removed[ruleID] = true
}

// nextRetry is when failed symbols are due again, zero if there are none.
func (n *newRules) nextRetry() time.Time {
	n.mu.Lock()
	defer n.mu.Unlock()
	if len(n.retry) == 0 {
		return time.Time{}
	}
	return n.retryAt
}

// takeNew removes up to ChunkSize symbols' worth of work from the queue. Every waiting rule gets a
// share, so a rule on thousands of symbols does not hold up the ones behind it. Bindings that a
// pass has evaluated in the meantime are skipped.
func (w *Worker) takeNew() []newRule {
	n := &w.new
	n.mu.Lock()
	defer n.mu.Unlock()
	if len(n.retry) > 0 && !w.cfg.Clock.Now().Before(n.retryAt) {
		n.queue = append(n.queue, n.retry...)
		n.retry = nil
	}
	if len(n.queue) == 0 {
		return nil
	}
	share := max(1, w.cfg.ChunkSize/len(n.queue))
	var taken, rest []newRule
	symbols := map[string]bool{}
	i := 0
	for ; i < len(n.queue) && len(symbols) < w.cfg.ChunkSize; i++ {
		nr := n.queue[i]
		if n.removed[nr.rule.ID] {
			continue
		}
		part := newRule{rule: nr.rule, tries: nr.tries}
		for len(nr.symbols) > 0 && len(part.symbols) < share {
			sym := nr.symbols[0]
			nr.symbols = nr.symbols[1:]
			if _, done := w.through[Key{RuleID: nr.rule.ID, Symbol: sym}]; !done {
				part.symbols = append(part.symbols, sym)
				symbols[sym] = true
			}
		}
		if len(part.symbols) > 0 {
			taken = append(taken, part)
		}
		if len(nr.symbols) > 0 {
			rest = append(rest, nr)
		}
	}
	n.queue = append(append([]newRule(nil), n.queue[i:]...), rest...)
	return taken
}

// evalNew evaluates one chunk of the waiting new rules and reports whether there was any work.
func (w *Worker) evalNew(ctx context.Context) bool {
	taken := w.takeNew()
	if len(taken) == 0 || ctx.Err() != nil {
		return false
	}
	needs := map[string]backtest.Need{}
	bySym := map[string][]*Rule{}
	var syms []string
	for _, nr := range taken {
		for _, sym := range nr.symbols {
			if _, ok := needs[sym]; !ok {
				syms = append(syms, sym)
			}
			n := needs[sym]
			n.Add(nr.rule.Deps)
			needs[sym] = n
			bySym[sym] = append(bySym[sym], nr.rule)
		}
	}
	// The Warmup lane: ahead of the daily pass, behind backtests.
	data := backtest.LoadAll(ctx, w.cfg.Data, marketdata.Warmup, needs, w.cfg.Clock.Now(), w.cfg.Parallel)
	if ctx.Err() != nil {
		return false
	}
	var sum Summary
	if err := w.evalChunk(ctx, syms, data, bySym, &sum); err != nil {
		w.cfg.Log.Error("evaluating new daily rules failed; retrying", "rules", len(taken), "err", err)
		w.retryNew(taken, func(string) bool { return true })
		return true
	}
	w.retryNew(taken, func(sym string) bool {
		var de *backtest.DataError
		return errors.As(data[sym].Err, &de) && !de.Rejected
	})
	w.cfg.Log.Info("new daily rules evaluated", "rules", len(taken), "symbols", len(syms), "fired", sum.Fired, "stale", sum.Stale)
	return true
}

// retryNew schedules the failed symbols of the taken rules for RetryDelay from now.
func (w *Worker) retryNew(taken []newRule, failed func(sym string) bool) {
	n := &w.new
	n.mu.Lock()
	defer n.mu.Unlock()
	for _, nr := range taken {
		again := newRule{rule: nr.rule, tries: nr.tries + 1}
		for _, sym := range nr.symbols {
			if failed(sym) {
				again.symbols = append(again.symbols, sym)
			}
		}
		if len(again.symbols) == 0 || again.tries >= maxNewTries {
			continue
		}
		if len(n.retry) == 0 {
			n.retryAt = w.cfg.Clock.Now().Add(w.cfg.RetryDelay)
		}
		n.retry = append(n.retry, again)
	}
}
