package daily

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"hackathon-backend/app/backtest"
	"hackathon-backend/app/marketdata"
	"hackathon-backend/app/marketdata/marketdatatest"
)

const smaPositive = `{"left": {"indicator": {"name": "sma", "interval": "1day", "time_period": 1}}, "op": "gt", "right": {"value": 0}}`

func (s *store) add(w *Worker, r Rule) {
	s.mu.Lock()
	s.rules = append(s.rules, r)
	s.mu.Unlock()
	w.AddRule(r)
}

func (s *store) firings() map[string]int {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := map[string]int{}
	for _, a := range s.alerts {
		out[a.RuleID+" "+a.Symbol+" "+a.TriggeredAt.Format(time.DateOnly)]++
	}
	return out
}

func startWorker(t *testing.T, w *Worker) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _ = w.Run(ctx) }()
	t.Cleanup(func() { cancel(); <-done })
}

// A new rule that is already true fires at once, on every market, and the next pass does not
// repeat it.
func TestNewRuleFiresOnCreation(t *testing.T) {
	fc := marketdatatest.NewClient()
	fc.Series["BTC/USD|1day"] = candles("BTC/USD", 1, 1, 1, 5)
	fc.Series["AAPL|1day"] = candles("AAPL", 1, 1, 1, 5)
	st := newStore()
	clk := newClock(passTime)
	w := New(Config{Rules: st, Sink: st, Data: fc, Clock: clk})
	startWorker(t, w)
	<-clk.waiting // the catch-up pass had nothing to do

	st.add(w, rule(t, "n", daily20, "BTC/USD", "AAPL"))
	<-st.done
	<-clk.waiting
	want := map[string]int{"n BTC/USD 2026-11-04": 1, "n AAPL 2026-11-04": 1}
	if got := st.firings(); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("after creation: %v, want %v", got, want)
	}
	// Next day the condition still holds: the pass must not fire again.
	fc.Series["BTC/USD|1day"] = candles("BTC/USD", 1, 1, 1, 5, 9)
	clk.Set(time.Date(2026, 11, 6, 0, 5, 0, 0, time.UTC))
	<-clk.waiting
	if got := st.firings(); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("after the next pass: %v, want %v", got, want)
	}
}

// A rule created while a long pass runs is evaluated between its chunks, exactly once, also when
// the pass itself lists the rule.
func TestNewRuleDuringPass(t *testing.T) {
	fc := marketdatatest.NewClient()
	for _, s := range []string{"A1/USDT", "A2/USDT", "A3/USDT"} {
		fc.Series[s+"|1day"] = candles(s, 1, 2, 3)
	}
	st := newStore(rule(t, "old", smaPositive, "A1/USDT", "A2/USDT", "A3/USDT"))
	g := &gated{Client: fc, sym: "A2/USDT", release: make(chan struct{})}
	w := New(Config{Rules: st, Sink: st, Data: g, Clock: newClock(passTime), ChunkSize: 1, Markets: []backtest.Market{backtest.CryptoFX}})
	inPass := rule(t, "inpass", smaPositive, "A3/USDT")
	st.rules = append(st.rules, inPass)
	startWorker(t, w)
	for len(st.firings()) < 3 { // A3 (two bindings) and A1 are done, A2 blocks
		<-st.done
	}
	w.AddRule(inPass)
	st.add(w, rule(t, "late", smaPositive, "A1/USDT", "A3/USDT"))
	close(g.release)
	for len(st.firings()) < 6 {
		<-st.done
	}
	for k, n := range st.firings() {
		if n != 1 {
			t.Errorf("%s fired %d times", k, n)
		}
	}
}

// Nothing is written for a rule once RemoveRule has returned, even if it was being evaluated.
func TestRemovedRuleWritesNothing(t *testing.T) {
	fc := marketdatatest.NewClient()
	fc.Series["BTC/USD|1day"] = candles("BTC/USD", 1, 2, 3)
	fc.Series["ETH/USD|1day"] = candles("ETH/USD", 1, 2, 3)
	st := newStore()
	g := &gated{Client: fc, sym: "BTC/USD", release: make(chan struct{})}
	clk := newClock(passTime)
	w := New(Config{Rules: st, Sink: st, Data: g, Clock: clk})
	startWorker(t, w)
	<-clk.waiting
	w.AddRule(rule(t, "gone", smaPositive, "BTC/USD"))
	w.RemoveRule("gone")
	close(g.release)
	w.AddRule(rule(t, "kept", smaPositive, "ETH/USD"))
	<-st.done
	if got := st.firings(); len(got) != 1 || got["kept ETH/USD 2026-11-03"] != 1 {
		t.Fatalf("firings %v", got)
	}
}

// flaky fails the first calls for candles, as during an API outage.
type flaky struct {
	*marketdatatest.Client
	failures atomic.Int32
}

func (f *flaky) TimeSeries(ctx context.Context, p marketdata.Priority, s string, iv marketdata.Interval, n int) ([]marketdata.Candle, error) {
	if f.failures.Add(-1) >= 0 {
		return nil, errors.New("connection reset")
	}
	return f.Client.TimeSeries(ctx, p, s, iv, n)
}

func TestNewRuleRetriesFailedCandles(t *testing.T) {
	fc := marketdatatest.NewClient()
	fc.Series["BTC/USD|1day"] = candles("BTC/USD", 1, 2, 3)
	st := newStore()
	clk := newClock(passTime)
	fl := &flaky{Client: fc}
	w := New(Config{Rules: st, Sink: st, Data: fl, Clock: clk})
	startWorker(t, w)
	<-clk.waiting
	fl.failures.Store(1)
	st.add(w, rule(t, "n", smaPositive, "BTC/USD"))
	<-clk.waiting
	if len(st.firings()) != 0 {
		t.Fatal("fired without candles")
	}
	clk.Set(passTime.Add(time.Minute))
	<-st.done
	if got := st.firings(); got["n BTC/USD 2026-11-03"] != 1 {
		t.Fatalf("not retried: %v", got)
	}
}

// Every waiting rule gets a share of a chunk: a small rule does not wait for a huge one.
func TestTakeNewIsFair(t *testing.T) {
	w := New(Config{ChunkSize: 4, Clock: newClock(passTime)})
	big := Rule{ID: "big"}
	for i := range 100 {
		big.Symbols = append(big.Symbols, fmt.Sprintf("S%d", i))
	}
	w.AddRule(big)
	w.AddRule(Rule{ID: "small", Symbols: []string{"X"}})
	got := w.takeNew()
	if len(got) != 2 || len(got[0].symbols) != 2 || got[1].rule.ID != "small" {
		t.Fatalf("first chunk %+v", got)
	}
	total := 2
	for part := w.takeNew(); len(part) > 0; part = w.takeNew() {
		total += len(part[0].symbols)
	}
	if total != 100 {
		t.Fatalf("evaluated %d of 100 symbols", total)
	}
}
