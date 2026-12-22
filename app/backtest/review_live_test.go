package backtest

import (
	"context"
	"fmt"
	"math"
	"os"
	"sort"
	"testing"
	"time"

	"hackathon-backend/app/indicator"
	"hackathon-backend/app/marketdata"
)

// Review: local indicators vs Twelve Data's own indicator endpoint on the same candles (level 4:
// within 0.5%; daily expectations come from the API's values). Spends ~7 credits per
// (symbol, interval). Run with REVIEW_LIVE=1 and TWELVEDATA_API_KEY set.
func TestReviewLiveIndicatorsMatchAPI(t *testing.T) {
	if os.Getenv("REVIEW_LIVE") == "" {
		t.Skip("REVIEW_LIVE not set")
	}
	md := marketdata.NewService(marketdata.Config{APIKey: os.Getenv("TWELVEDATA_API_KEY")})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	go md.Run(ctx)
	specs := []indicator.Spec{
		{Name: "rsi", Params: map[string]float64{"time_period": 14}},
		{Name: "sma", Params: map[string]float64{"time_period": 20}},
		{Name: "ema", Params: map[string]float64{"time_period": 20}},
		{Name: "roc", Params: map[string]float64{"time_period": 10}},
		{Name: "macd", Params: map[string]float64{"fast_period": 12, "slow_period": 26, "signal_period": 9}},
		{Name: "bbands", Params: map[string]float64{"time_period": 20, "sd": 2}},
	}
	type job struct {
		sym string
		iv  marketdata.Interval
	}
	jobs := []job{{"AAPL", marketdata.Day1}, {"SPY", marketdata.Day1}, {"BTC/USD", marketdata.Day1}, {"EUR/USD", marketdata.Day1},
		{"EUR/USD", marketdata.Min1}, {"BTC/USD", marketdata.Min5}, {"ETH/USD", marketdata.Hour1}}
	now := time.Now()
	for _, j := range jobs {
		cs, err := md.TimeSeries(ctx, marketdata.Interactive, j.sym, j.iv, 500)
		if err != nil {
			t.Errorf("%s %s: %v", j.sym, j.iv, err)
			continue
		}
		var closed []marketdata.Candle
		if j.iv == marketdata.Day1 {
			closed = ClosedBars(cs, MarketOf(j.sym), now)
		} else {
			cut := now.UTC().Truncate(j.iv.Duration())
			for _, c := range cs {
				if c.Start.Before(cut) {
					closed = append(closed, c)
				}
			}
		}
		key := func(tm time.Time) string { return tm.Format("2006-01-02 15:04") }
		for _, s := range specs {
			s.Interval = j.iv
			def, _ := indicator.Lookup(s.Name)
			outs := def.Outputs
			if outs == nil {
				outs = []string{s.Name}
			}
			local := map[string]map[string]float64{} // output → time → value
			for _, o := range outs {
				ss := s
				if def.Outputs != nil {
					ss.Output = o
				}
				bank := indicator.NewBank()
				cur := map[string]float64{}
				_ = bank.Acquire(ss, cur)
				local[o] = map[string]float64{}
				for _, c := range closed {
					bank.Push(c.Close, cur)
					if v, ok := cur[ss.Key()]; ok {
						local[o][key(c.Start)] = v
					}
				}
			}
			pts, err := md.Indicator(ctx, marketdata.Interactive, j.sym, s.Name, j.iv, s.Query(), 500)
			if err != nil {
				t.Errorf("%s %s %s: %v", j.sym, j.iv, s.Name, err)
				continue
			}
			sort.Slice(pts, func(a, b int) bool { return pts[a].Start.Before(pts[b].Start) })
			for _, o := range outs {
				worst, worstAbs, n := 0.0, 0.0, 0
				var at string
				for _, p := range pts[max(0, len(pts)-60):] {
					api, ok := p.Values[o]
					lv, ok2 := local[o][key(p.Start)]
					if !ok || !ok2 {
						continue
					}
					n++
					d := math.Abs(lv - api)
					rel := d / math.Max(math.Abs(api), 1e-12)
					if s.Name == "macd" || s.Name == "roc" { // near-zero lines: relative to price scale instead
						rel = d / (closed[len(closed)-1].Close * 1e-3)
					}
					if rel > worst {
						worst, worstAbs, at = rel, d, key(p.Start)
					}
				}
				flag := ""
				if worst > 0.005 {
					flag = "  <-- over 0.5%"
				}
				t.Logf("%-8s %-5s %-6s %-12s n=%2d worst=%.5f%% abs=%.3g at %s%s", j.sym, j.iv, s.Name, o, n, 100*worst, worstAbs, at, flag)
				if n == 0 {
					t.Errorf("%s %s %s %s: no overlapping points", j.sym, j.iv, s.Name, o)
				}
			}
		}
	}
	_ = fmt.Sprint
}
