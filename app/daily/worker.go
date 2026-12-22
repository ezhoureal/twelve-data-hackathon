package daily

import (
	"cmp"
	"context"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"hackathon-backend/app/backtest"
	"hackathon-backend/app/condition"
	"hackathon-backend/app/marketdata"
)

// Config of the worker. Rules, Sink and Data are required.
type Config struct {
	Rules RuleSource
	Sink  Sink
	Data  marketdata.Client
	Clock Clock // default: wall clock
	// Markets to schedule; default backtest.Markets(). Symbols are assigned with backtest.MarketOf.
	Markets []backtest.Market
	// Delay after a market's candle closes before its run (the API needs a moment); default 5m.
	Delay time.Duration
	// RetryDelay after a failed pass; default 1m.
	RetryDelay time.Duration
	Parallel   int // concurrent endpoint (fundamentals) calls; default 8
	// ChunkSize is how many symbols are loaded and committed together, so alerts are saved as the
	// pass goes; default marketdata.MaxBatch, whose candles cost one credit.
	ChunkSize int
	Log       *slog.Logger
}

// Worker is the daily scheduler. Run it in one goroutine, which alone evaluates and owns the edge
// states; AddRule and RemoveRule are safe from any goroutine.
type Worker struct {
	cfg Config
	new newRules
	// through is the date of the newest bar evaluated per binding. The next pass walks every
	// bar after it, so a bar that was late at pass time (or a missed pass) is still evaluated.
	// In memory: after a restart a binding resumes from its newest bar.
	through map[Key]string
	// states mirrors the persisted edge states: loaded by each pass, updated by each commit. Nil
	// until the first pass has loaded them.
	states map[Key]State
}

// New fills defaults and returns a worker.
func New(cfg Config) *Worker {
	if cfg.Clock == nil {
		cfg.Clock = realClock{}
	}
	if cfg.Markets == nil {
		cfg.Markets = backtest.Markets()
	}
	if cfg.Delay == 0 {
		cfg.Delay = 5 * time.Minute
	}
	if cfg.RetryDelay == 0 {
		cfg.RetryDelay = time.Minute
	}
	if cfg.ChunkSize <= 0 {
		cfg.ChunkSize = marketdata.MaxBatch
	}
	if cfg.Parallel == 0 {
		cfg.Parallel = 8
	}
	if cfg.Log == nil {
		cfg.Log = slog.Default()
	}
	return &Worker{cfg: cfg, through: map[Key]string{}, new: newRules{removed: map[string]bool{}, wake: make(chan struct{}, 1)}}
}

// NextRun is the first scheduled run of market m strictly after now: the close of a
// daily candle plus delay.
func NextRun(m backtest.Market, delay time.Duration, now time.Time) time.Time {
	local := now.In(m.Loc)
	for d := -2; ; d++ {
		at := m.ClosesAt(local.AddDate(0, 0, d)).Add(delay)
		if at.After(now) {
			return at
		}
	}
}

// Run evaluates every market once at start (catch-up after a restart; passes are
// idempotent), then each market at its NextRun, until ctx is done. A failed pass is
// retried after RetryDelay. New rules are evaluated as they arrive.
func (w *Worker) Run(ctx context.Context) error {
	c := w.cfg.Clock
	due := make([]time.Time, len(w.cfg.Markets))
	for i := range due {
		due[i] = c.Now() // catch-up pass
	}
	for {
		now := c.Now()
		next := time.Time{}
		for i, m := range w.cfg.Markets {
			if !due[i].After(now) {
				if _, err := w.RunOnce(ctx, m); err != nil {
					if ctx.Err() != nil {
						return ctx.Err()
					}
					w.cfg.Log.Error("daily pass failed", "market", m.Name, "err", err)
					due[i] = now.Add(w.cfg.RetryDelay)
				} else {
					due[i] = NextRun(m, w.cfg.Delay, c.Now())
				}
			}
			if next.IsZero() || due[i].Before(next) {
				next = due[i]
			}
		}
		for w.states != nil && w.evalNew(ctx) {
		}
		if at := w.new.nextRetry(); !at.IsZero() && at.Before(next) {
			next = at
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-w.new.wake:
		case <-c.After(next.Sub(c.Now())):
		}
	}
}

// Summary describes one pass.
type Summary struct {
	Market              string
	Symbols, Bindings   int
	Fired, Reset, Stale int // Stale: bindings skipped because the symbol's candles failed to load
}

// RunOnce runs one pass for market m. Symbols are loaded and evaluated in chunks of
// ChunkSize, the symbols with the most bindings first; each chunk's firings and state changes
// are committed at once (one transaction) before the next chunk loads, so the first alerts
// land within about a minute of the close instead of after the whole pass. Each binding
// (rule, symbol) belongs to exactly one chunk. Unknown leaves a binding untouched. Rules created
// during the pass are evaluated between chunks, so a long pass does not hold them up.
func (w *Worker) RunOnce(ctx context.Context, m backtest.Market) (Summary, error) {
	sum := Summary{Market: m.Name}
	rules, states, err := w.cfg.Rules.DailyRules(ctx)
	if err != nil {
		return sum, fmt.Errorf("list daily rules: %w", err)
	}
	w.states = states
	w.forgetDeleted(rules)
	needs := map[string]backtest.Need{}
	bySym := map[string][]*Rule{}
	for i := range rules {
		r := &rules[i]
		if !r.Deps.Daily() {
			continue
		}
		for _, sym := range r.Symbols {
			if backtest.MarketOf(sym).Name != m.Name || slices.Contains(bySym[sym], r) {
				continue
			}
			n := needs[sym]
			n.Add(r.Deps)
			needs[sym] = n
			bySym[sym] = append(bySym[sym], r)
		}
	}
	sum.Symbols = len(needs)
	if len(needs) == 0 {
		return sum, nil
	}
	syms := make([]string, 0, len(needs))
	for sym := range needs {
		syms = append(syms, sym)
	}
	slices.SortFunc(syms, func(a, b string) int { // most bindings first, then by name
		if c := cmp.Compare(len(bySym[b]), len(bySym[a])); c != 0 {
			return c
		}
		return cmp.Compare(a, b)
	})

	for chunk := range slices.Chunk(syms, w.cfg.ChunkSize) {
		part := make(map[string]backtest.Need, len(chunk))
		for _, sym := range chunk {
			part[sym] = needs[sym]
		}
		data := backtest.LoadAll(ctx, w.cfg.Data, marketdata.Background, part, w.cfg.Clock.Now(), w.cfg.Parallel)
		if ctx.Err() != nil {
			return sum, ctx.Err()
		}
		if err := w.evalChunk(ctx, chunk, data, bySym, &sum); err != nil {
			return sum, err
		}
		w.evalNew(ctx)
	}
	w.cfg.Log.Info("daily pass done", "market", sum.Market, "symbols", sum.Symbols, "bindings", sum.Bindings,
		"fired", sum.Fired, "reset", sum.Reset, "stale", sum.Stale)
	return sum, nil
}

// evalChunk evaluates every binding of the chunk's symbols, walking each binding over the bars
// after the newest one it has seen, and commits the chunk.
func (w *Worker) evalChunk(ctx context.Context, chunk []string, data map[string]*backtest.SymbolData,
	bySym map[string][]*Rule, sum *Summary) error {
	var ts []Transition
	var as []Alert
	through := map[Key]string{}
	states := map[Key]State{}
	for _, sym := range chunk {
		sd := data[sym]
		if sd.Err != nil {
			w.cfg.Log.Warn("daily data unavailable; bindings keep their state", "symbol", sym, "err", sd.Err)
		}
		for _, e := range sd.Partial {
			w.cfg.Log.Warn("daily value unavailable; dependent comparisons are unknown", "symbol", sym, "err", e)
		}
		for _, r := range bySym[sym] {
			sum.Bindings++
			if sd.Err != nil || len(sd.Bars) == 0 {
				sum.Stale++
				continue
			}
			n := len(sd.Bars)
			key := Key{RuleID: r.ID, Symbol: sym}
			from := n - 1 // a binding seen for the first time is judged on its newest bar
			if last, ok := w.through[key]; ok {
				from = n
				for i := n - 1; i >= 0 && sd.Bars[i].Date > last; i-- {
					from = i
				}
			}
			st := w.states[key]
			for i := from; i < n; i++ {
				cur := &sd.Bars[i].Snap
				var prev *condition.Snapshot
				if i > 0 {
					prev = &sd.Bars[i-1].Snap
				}
				date, err := time.Parse(backtest.DateLayout, sd.Bars[i].Date)
				if err != nil {
					return err
				}
				fire, next := condition.Edge(st.WasTrue, r.Cond.Eval(prev, cur, sd.Fields, sym))
				switch {
				case fire:
					st.FireSeq++
					ts = append(ts, Transition{RuleID: r.ID, Symbol: sym, WasTrue: true, FireSeq: st.FireSeq, At: date})
					as = append(as, Alert{RuleID: r.ID, UserID: r.UserID, Symbol: sym, FireSeq: st.FireSeq, TriggeredAt: date,
						Values: r.Cond.Values(cur, sd.Fields, sym)})
					sum.Fired++
				case next != st.WasTrue:
					ts = append(ts, Transition{RuleID: r.ID, Symbol: sym, WasTrue: next, FireSeq: st.FireSeq, At: date})
					sum.Reset++
				}
				st.WasTrue = next
			}
			through[key] = sd.Bars[n-1].Date
			states[key] = st
		}
	}
	if err := w.commit(ctx, ts, as); err != nil {
		return err
	}
	for k, d := range through { // only after the commit: a failed chunk is re-walked on retry
		w.through[k] = d
		w.states[k] = states[k]
	}
	return nil
}

// commit saves a chunk without the rules deleted while it was evaluated. RemoveRule waits for it,
// so nothing is written for a rule once its removal has returned.
func (w *Worker) commit(ctx context.Context, ts []Transition, as []Alert) error {
	w.new.mu.Lock()
	defer w.new.mu.Unlock()
	ts = slices.DeleteFunc(ts, func(t Transition) bool { return w.new.removed[t.RuleID] })
	as = slices.DeleteFunc(as, func(a Alert) bool { return w.new.removed[a.RuleID] })
	if len(ts) == 0 {
		return nil
	}
	if err := w.cfg.Sink.Commit(ctx, ts, as); err != nil {
		return fmt.Errorf("commit daily pass: %w", err)
	}
	return nil
}

// forgetDeleted drops the evaluation marks of rules that no longer exist.
func (w *Worker) forgetDeleted(rules []Rule) {
	live := make(map[string]bool, len(rules))
	for _, r := range rules {
		live[r.ID] = true
	}
	for k := range w.through {
		if !live[k.RuleID] {
			delete(w.through, k)
		}
	}
	w.new.mu.Lock()
	defer w.new.mu.Unlock()
	for id := range w.new.removed {
		if !live[id] {
			delete(w.new.removed, id)
		}
	}
}
