package daily

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"hackathon-backend/app/backtest"
	"hackathon-backend/app/condition"
	"hackathon-backend/app/marketdata"
	"hackathon-backend/app/marketdata/marketdatatest"
)

// store is a fake RuleSource + Sink that applies commits, like the real store would.
type store struct {
	mu      sync.Mutex
	rules   []Rule
	states  map[Key]State
	alerts  []Alert
	commits int
	fail    error
	done    chan struct{} // receives after every commit (buffered)
}

func newStore(rules ...Rule) *store {
	return &store{rules: rules, states: map[Key]State{}, done: make(chan struct{}, 100)}
}

func (s *store) DailyRules(context.Context) ([]Rule, map[Key]State, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := make(map[Key]State, len(s.states))
	for k, v := range s.states {
		st[k] = v
	}
	return s.rules, st, s.fail
}

func (s *store) Commit(_ context.Context, ts []Transition, as []Alert) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, t := range ts {
		s.states[Key{t.RuleID, t.Symbol}] = State{WasTrue: t.WasTrue, FireSeq: t.FireSeq}
	}
	s.alerts = append(s.alerts, as...)
	s.commits++
	s.done <- struct{}{}
	return nil
}

func rule(t *testing.T, id, cond string, syms ...string) Rule {
	t.Helper()
	c, d, err := condition.Parse(json.RawMessage(cond))
	if err != nil {
		t.Fatal(err)
	}
	return Rule{ID: id, UserID: "u-" + id, Symbols: syms, Cond: c, Deps: d}
}

func candles(sym string, closes ...float64) []marketdata.Candle {
	loc := backtest.MarketOf(sym).Loc
	var cs []marketdata.Candle
	for i, c := range closes {
		cs = append(cs, marketdata.Candle{Start: time.Date(2026, 11, 1+i, 0, 0, 0, 0, loc), Close: c})
	}
	return cs
}

// lanes records the priority of every data call.
type lanes struct {
	*marketdatatest.Client
	mu  sync.Mutex
	got map[marketdata.Priority]int
}

func (l *lanes) note(p marketdata.Priority) {
	l.mu.Lock()
	l.got[p]++
	l.mu.Unlock()
}
func (l *lanes) TimeSeries(ctx context.Context, p marketdata.Priority, s string, iv marketdata.Interval, n int) ([]marketdata.Candle, error) {
	l.note(p)
	return l.Client.TimeSeries(ctx, p, s, iv, n)
}
func (l *lanes) Endpoint(ctx context.Context, p marketdata.Priority, e, s string) (json.RawMessage, error) {
	l.note(p)
	return l.Client.Endpoint(ctx, p, e, s)
}
func (l *lanes) Indicator(ctx context.Context, p marketdata.Priority, s, n string, iv marketdata.Interval, ps map[string]string, o int) ([]marketdata.IndicatorPoint, error) {
	l.note(p)
	return l.Client.Indicator(ctx, p, s, n, iv, ps, o)
}

type fakeClock struct {
	mu      sync.Mutex
	now     time.Time
	waiters []waiter
	waiting chan struct{}
}

type waiter struct {
	at time.Time
	ch chan time.Time
}

func newClock(t time.Time) *fakeClock { return &fakeClock{now: t, waiting: make(chan struct{}, 100)} }

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) After(d time.Duration) <-chan time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	ch := make(chan time.Time, 1)
	c.waiters = append(c.waiters, waiter{c.now.Add(d), ch})
	c.waiting <- struct{}{}
	return ch
}

func (c *fakeClock) Set(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = t
	keep := c.waiters[:0]
	for _, w := range c.waiters {
		if !w.at.After(t) {
			w.ch <- t
		} else {
			keep = append(keep, w)
		}
	}
	c.waiters = keep
}

// Nov 1..4 candles exist; at Nov 5 12:00 UTC all four are closed for both markets.
var passTime = time.Date(2026, 11, 5, 12, 0, 0, 0, time.UTC)

const daily20 = `{"left": {"price": {}}, "op": "gt", "right": {"indicator": {"name": "sma", "interval": "1day", "time_period": 2}}}`

func TestRunOnceEdgesAreExactlyOnce(t *testing.T) {
	fc := &lanes{Client: marketdatatest.NewClient(), got: map[marketdata.Priority]int{}}
	fc.Series["BTC/USD|1day"] = candles("BTC/USD", 1, 1, 1, 5) // last close above sma(2)=3
	st := newStore(rule(t, "r1", daily20, "BTC/USD", "AAPL"))
	clk := newClock(passTime)
	w := New(Config{Rules: st, Sink: st, Data: fc, Clock: clk})
	ctx := context.Background()

	sum, err := w.RunOnce(ctx, backtest.CryptoFX)
	if err != nil {
		t.Fatal(err)
	}
	if sum.Symbols != 1 || sum.Fired != 1 || len(st.alerts) != 1 {
		t.Fatalf("summary %+v alerts %v", sum, st.alerts)
	}
	a := st.alerts[0]
	if a.RuleID != "r1" || a.UserID != "u-r1" || a.Symbol != "BTC/USD" || a.FireSeq != 1 ||
		!a.TriggeredAt.Equal(time.Date(2026, 11, 4, 0, 0, 0, 0, time.UTC)) || a.Values["price"] != 5 {
		t.Fatalf("alert %+v", a)
	}
	if fc.got[marketdata.Background] == 0 || len(fc.got) != 1 {
		t.Fatalf("lanes %v", fc.got)
	}
	if _, ok := st.states[Key{"r1", "AAPL"}]; ok {
		t.Fatal("crypto pass touched a stock binding")
	}

	// Same bar again (restart, re-run): no second alert, no commit.
	if sum, _ := w.RunOnce(ctx, backtest.CryptoFX); sum.Fired != 0 || st.commits != 1 {
		t.Fatalf("re-run fired: %+v commits %d", sum, st.commits)
	}
	// New bar where the condition is false: reset, no alert.
	fc.Series["BTC/USD|1day"] = candles("BTC/USD", 1, 1, 1, 5, 1)
	clk.Set(passTime.AddDate(0, 0, 1))
	if sum, _ := w.RunOnce(ctx, backtest.CryptoFX); sum.Reset != 1 || st.states[Key{"r1", "BTC/USD"}] != (State{false, 1}) {
		t.Fatalf("reset: %+v %v", sum, st.states)
	}
	// True again: fires with the next fire_seq.
	fc.Series["BTC/USD|1day"] = candles("BTC/USD", 1, 1, 1, 5, 1, 9)
	clk.Set(passTime.AddDate(0, 0, 2))
	w.RunOnce(ctx, backtest.CryptoFX)
	if len(st.alerts) != 2 || st.alerts[1].FireSeq != 2 || st.alerts[1].TriggeredAt.Day() != 6 {
		t.Fatalf("second firing %+v", st.alerts)
	}
}

func TestRunOnceUnknownLeavesState(t *testing.T) {
	fc := marketdatatest.NewClient()
	fc.Series["AAPL|1day"] = candles("AAPL", 10, 11)
	fieldRule := rule(t, "f", `{"left": {"field": "statistics.valuations_metrics.trailing_pe"}, "op": "lt", "right": {"value": 30}}`, "AAPL")
	remoteRule := rule(t, "x", `{"left": {"indicator": {"name": "adx", "interval": "1day"}}, "op": "gt", "right": {"value": 1}}`, "AAPL")
	st := newStore(fieldRule, remoteRule)
	st.states[Key{"f", "AAPL"}] = State{WasTrue: true, FireSeq: 3}
	st.states[Key{"x", "AAPL"}] = State{WasTrue: true, FireSeq: 1}
	fc.Err = nil
	w := New(Config{Rules: st, Sink: st, Data: &failing{fc}, Clock: newClock(passTime)})
	sum, err := w.RunOnce(context.Background(), backtest.USStocks)
	if err != nil {
		t.Fatal(err)
	}
	if sum.Bindings != 2 || sum.Fired+sum.Reset != 0 || st.commits != 0 {
		t.Fatalf("unknown changed state: %+v", sum)
	}
	// Candles failing: bindings are stale and untouched.
	fc.Err = errors.New("down")
	if sum, _ := w.RunOnce(context.Background(), backtest.USStocks); sum.Stale != 2 || st.commits != 0 {
		t.Fatalf("stale: %+v", sum)
	}
}

// failing serves candles but fails every endpoint and indicator call (transient).
type failing struct{ *marketdatatest.Client }

func (f *failing) Endpoint(context.Context, marketdata.Priority, string, string) (json.RawMessage, error) {
	return nil, errors.New("timeout")
}
func (f *failing) Indicator(context.Context, marketdata.Priority, string, string, marketdata.Interval, map[string]string, int) ([]marketdata.IndicatorPoint, error) {
	return nil, errors.New("timeout")
}

func TestRunOnceCrossingUsesLastTwoBars(t *testing.T) {
	fc := marketdatatest.NewClient()
	fc.Series["MSFT|1day"] = candles("MSFT", 500, 470, 455)
	fc.Endpoints["earnings|MSFT"] = json.RawMessage(`{"earnings": [{"surprise_prc": 3.6}]}`)
	r := rule(t, "c", `{"all": [{"left": {"price": {}}, "op": "crosses_below", "right": {"value": 460}},
		{"left": {"field": "earnings.earnings.0.surprise_prc"}, "op": "lt", "right": {"value": 5}}]}`, "MSFT")
	st := newStore(r)
	w := New(Config{Rules: st, Sink: st, Data: fc, Clock: newClock(passTime)})
	if sum, _ := w.RunOnce(context.Background(), backtest.USStocks); sum.Fired != 1 {
		t.Fatalf("crossing: %+v", sum)
	}
	if v := st.alerts[0].Values; v["earnings.earnings.0.surprise_prc"] != 3.6 || v["price"] != 455 {
		t.Fatalf("values %v", v)
	}
}

func TestNextRun(t *testing.T) {
	delay := 5 * time.Minute
	cases := []struct {
		m        backtest.Market
		now, due time.Time
	}{
		{backtest.CryptoFX, time.Date(2026, 12, 12, 15, 0, 0, 0, time.UTC), time.Date(2026, 12, 13, 0, 5, 0, 0, time.UTC)},
		{backtest.CryptoFX, time.Date(2026, 12, 13, 0, 2, 0, 0, time.UTC), time.Date(2026, 12, 13, 0, 5, 0, 0, time.UTC)},
		{backtest.CryptoFX, time.Date(2026, 12, 13, 0, 5, 0, 0, time.UTC), time.Date(2026, 12, 14, 0, 5, 0, 0, time.UTC)},
		// 16:15 close + 5 min delay = 16:20 New York = 21:20 UTC in December (EST).
		{backtest.USStocks, time.Date(2026, 12, 11, 15, 0, 0, 0, time.UTC), time.Date(2026, 12, 11, 21, 20, 0, 0, time.UTC)},
		{backtest.USStocks, time.Date(2026, 12, 11, 23, 0, 0, 0, time.UTC), time.Date(2026, 12, 12, 21, 20, 0, 0, time.UTC)},
		// Summer (EDT): 20:20 UTC.
		{backtest.USStocks, time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC), time.Date(2026, 7, 1, 20, 20, 0, 0, time.UTC)},
	}
	for _, c := range cases {
		if got := NextRun(c.m, delay, c.now); !got.Equal(c.due) {
			t.Errorf("%s at %v: %v, want %v", c.m.Name, c.now, got.UTC(), c.due)
		}
	}
}

func TestRunSchedulesAndRetries(t *testing.T) {
	fc := marketdatatest.NewClient()
	start := time.Date(2026, 11, 4, 12, 0, 0, 0, time.UTC) // Nov 1..3 closed for crypto
	fc.Series["BTC/USD|1day"] = candles("BTC/USD", 1, 1, 5, 1)
	st := newStore(rule(t, "r", daily20, "BTC/USD"))
	clk := newClock(start)
	w := New(Config{Rules: st, Sink: st, Data: fc, Clock: clk, Markets: []backtest.Market{backtest.CryptoFX}})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error)
	go func() { done <- w.Run(ctx) }()

	<-st.done // catch-up pass at start fires on Nov 3 (close 5 > sma 3)
	<-clk.waiting
	if st.alerts[0].TriggeredAt.Day() != 3 {
		t.Fatalf("catch-up alert %+v", st.alerts)
	}
	// 00:05 UTC Nov 5: the Nov 4 candle (close 1) is closed → reset committed.
	clk.Set(time.Date(2026, 11, 5, 0, 5, 0, 0, time.UTC))
	<-st.done
	<-clk.waiting
	if st.states[Key{"r", "BTC/USD"}].WasTrue {
		t.Fatal("not reset on the scheduled pass")
	}
	// A failing pass is retried after RetryDelay.
	st.mu.Lock()
	st.fail = errors.New("db busy")
	st.mu.Unlock()
	fc.Series["BTC/USD|1day"] = candles("BTC/USD", 1, 1, 5, 1, 9)
	clk.Set(time.Date(2026, 11, 6, 0, 5, 0, 0, time.UTC))
	<-clk.waiting
	st.mu.Lock()
	st.fail = nil
	st.mu.Unlock()
	clk.Set(time.Date(2026, 11, 6, 0, 6, 0, 0, time.UTC))
	<-st.done
	if len(st.alerts) != 2 || st.alerts[1].FireSeq != 2 {
		t.Fatalf("retry: %+v", st.alerts)
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
