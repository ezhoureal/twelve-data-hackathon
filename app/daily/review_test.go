package daily

import (
	"context"
	"testing"
	"time"

	"hackathon-backend/app/backtest"
	"hackathon-backend/app/marketdata"
	"hackathon-backend/app/marketdata/marketdatatest"
)

// Review hypothesis R3: a pass only evaluates the last two bars it sees. If the API has not
// published the newest daily bar at pass time (or the engine was down for a day), that bar's
// edge is never evaluated: the next pass already compares two later bars.
func TestReviewLaggingBarIsNotSkipped(t *testing.T) {
	fc := marketdatatest.NewClient()
	r := rule(t, "x", `{"all": [{"left": {"price": {}}, "op": "crosses_below", "right": {"value": 460}},
		{"left": {"indicator": {"name": "sma", "interval": "1day", "time_period": 1}}, "op": "gt", "right": {"value": 0}}]}`, "BTC/USD")
	st := newStore(r)
	clk := newClock(time.Date(2026, 11, 5, 0, 5, 0, 0, time.UTC))
	w := New(Config{Rules: st, Sink: st, Data: fc, Clock: clk})

	// Nov 5 00:05: the Nov 4 bar is not published yet.
	fc.Series["BTC/USD|1day"] = candles("BTC/USD", 500, 470, 470)
	if _, err := w.RunOnce(context.Background(), backtest.CryptoFX); err != nil {
		t.Fatal(err)
	}
	// Nov 6 00:05: Nov 4 (470 → 455, the crossing) and Nov 5 are both there now.
	clk.Set(time.Date(2026, 11, 6, 0, 5, 0, 0, time.UTC))
	fc.Series["BTC/USD|1day"] = candles("BTC/USD", 500, 470, 470, 455, 450)
	if _, err := w.RunOnce(context.Background(), backtest.CryptoFX); err != nil {
		t.Fatal(err)
	}
	if len(st.alerts) != 1 {
		t.Fatalf("crossing on Nov 4 was skipped: %d alerts, want 1 (Nov 4)", len(st.alerts))
	}
}

// gated blocks TimeSeries for one symbol until release is closed.
type gated struct {
	*marketdatatest.Client
	sym     string
	release chan struct{}
}

func (g *gated) TimeSeries(ctx context.Context, p marketdata.Priority, s string, iv marketdata.Interval, n int) ([]marketdata.Candle, error) {
	if s == g.sym {
		<-g.release
	}
	return g.Client.TimeSeries(ctx, p, s, iv, n)
}

// A big pass commits chunk by chunk, symbols with the most bindings first: alerts for loaded
// symbols are saved while a slow symbol is still loading.
func TestReviewPassCommitsChunksBusiestFirst(t *testing.T) {
	fc := marketdatatest.NewClient()
	for _, s := range []string{"A1/USDT", "A2/USDT", "A3/USDT"} {
		fc.Series[s+"|1day"] = candles(s, 1, 2, 3)
	}
	const always = `{"left": {"indicator": {"name": "sma", "interval": "1day", "time_period": 1}}, "op": "gt", "right": {"value": 0}}`
	st := newStore(rule(t, "a", always, "A1/USDT", "A2/USDT"), rule(t, "b", always, "A2/USDT"), rule(t, "c", always, "A3/USDT"))
	g := &gated{Client: fc, sym: "A3/USDT", release: make(chan struct{})}
	w := New(Config{Rules: st, Sink: st, Data: g, Clock: newClock(time.Date(2026, 11, 5, 0, 5, 0, 0, time.UTC)), ChunkSize: 1})
	done := make(chan error, 1)
	go func() { _, err := w.RunOnce(context.Background(), backtest.CryptoFX); done <- err }()

	<-st.done // first chunk: A2/USDT (2 bindings)
	st.mu.Lock()
	first := append([]Alert(nil), st.alerts...)
	st.mu.Unlock()
	// The next chunk may already be committed too; what matters is what came first.
	if len(first) < 2 || first[0].Symbol != "A2/USDT" || first[1].Symbol != "A2/USDT" {
		t.Fatalf("first commit = %+v, want the two A2/USDT alerts", first)
	}
	<-st.done // A1/USDT, while A3/USDT is still loading
	st.mu.Lock()
	n := len(st.alerts)
	st.mu.Unlock()
	if n != 3 {
		t.Fatalf("after two chunks: %d alerts, want 3", n)
	}
	close(g.release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if len(st.alerts) != 4 || st.commits != 3 {
		t.Fatalf("pass end: %d alerts in %d commits, want 4 in 3", len(st.alerts), st.commits)
	}
}
