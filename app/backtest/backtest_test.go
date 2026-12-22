package backtest

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"hackathon-backend/app/condition"
	"hackathon-backend/app/indicator"
	"hackathon-backend/app/marketdata"
	"hackathon-backend/app/marketdata/marketdatatest"
)

func TestLocalIndicatorsMatchPublishedValues(t *testing.T) {
	pc, _ := loadPublic(t)
	fc := publicClient(t, pc)
	rsi := indicator.Spec{Name: "rsi", Interval: marketdata.Day1, Params: map[string]float64{"time_period": 14}}
	sma := indicator.Spec{Name: "sma", Interval: marketdata.Day1, Params: map[string]float64{"time_period": 20}}
	for sym, rows := range pc.Candles {
		sd := Load(context.Background(), fc, marketdata.Interactive, sym, Need{Indicators: []indicator.Spec{rsi, sma}}, publicNow, nil)
		if sd.Err != nil {
			t.Fatal(sd.Err)
		}
		bars := sd.Bars[len(sd.Bars)-len(rows):]
		var maxRSI, maxSMA float64
		for i, r := range rows {
			if bars[i].Date != r.Date {
				t.Fatalf("%s: bar %s vs row %s", sym, bars[i].Date, r.Date)
			}
			maxRSI = math.Max(maxRSI, math.Abs(bars[i].Snap.Indicators[rsi.Key()]-r.RSI))
			maxSMA = math.Max(maxSMA, math.Abs(bars[i].Snap.Indicators[sma.Key()]-r.SMA)/r.SMA)
		}
		if maxRSI > 0.05 || maxSMA > 1e-5 {
			t.Errorf("%s: max |rsi−api| %.4f, max sma rel err %.2g", sym, maxRSI, maxSMA)
		}
	}
}

func TestClosedBars(t *testing.T) {
	ny := USStocks.Loc
	stock := []marketdata.Candle{
		{Start: time.Date(2026, 12, 11, 0, 0, 0, 0, ny), Close: 2},
		{Start: time.Date(2026, 12, 10, 0, 0, 0, 0, ny), Close: 1},
		{Start: time.Date(2026, 12, 11, 0, 0, 0, 0, ny), Close: 3}, // duplicate date: later wins
	}
	cases := []struct {
		now  time.Time
		want int
	}{
		{time.Date(2026, 12, 11, 21, 14, 0, 0, time.UTC), 1}, // 16:14 ET
		{time.Date(2026, 12, 11, 21, 15, 0, 0, time.UTC), 2}, // 16:15 ET (close + StockCloseGrace)
	}
	for _, c := range cases {
		if got := ClosedBars(stock, USStocks, c.now); len(got) != c.want {
			t.Errorf("stock at %v: %d bars", c.now, len(got))
		}
	}
	if got := ClosedBars(stock, USStocks, time.Date(2026, 12, 12, 0, 0, 0, 0, time.UTC)); got[0].Close != 1 || got[1].Close != 3 {
		t.Errorf("order/dedup: %+v", got)
	}
	crypto := []marketdata.Candle{{Start: time.Date(2026, 12, 12, 0, 0, 0, 0, time.UTC)}}
	if len(ClosedBars(crypto, CryptoFX, time.Date(2026, 12, 12, 23, 59, 59, 0, time.UTC))) != 0 {
		t.Error("today's crypto candle counted before 00:00 UTC")
	}
	if len(ClosedBars(crypto, CryptoFX, time.Date(2026, 12, 13, 0, 0, 0, 0, time.UTC))) != 1 {
		t.Error("crypto candle not closed at 00:00 UTC")
	}
	if MarketOf("BTC/USD") != CryptoFX || MarketOf("EUR/USD") != CryptoFX || MarketOf("AAPL") != USStocks {
		t.Error("MarketOf")
	}
}

func dailyCandles(sym string, closes ...float64) []marketdata.Candle {
	loc := MarketOf(sym).Loc
	var cs []marketdata.Candle
	for i, c := range closes {
		cs = append(cs, marketdata.Candle{Start: time.Date(2026, 11, 1+i, 0, 0, 0, 0, loc), Close: c})
	}
	return cs
}

func points(name string, vals ...map[string]float64) []marketdata.IndicatorPoint {
	var out []marketdata.IndicatorPoint
	for i, v := range vals {
		out = append(out, marketdata.IndicatorPoint{Start: time.Date(2026, 11, 1+i, 0, 0, 0, 0, time.UTC), Values: v})
	}
	return out
}

func parseRule(t *testing.T, cond string, syms ...string) Rule {
	t.Helper()
	c, d, err := condition.Parse(json.RawMessage(cond))
	if err != nil {
		t.Fatal(err)
	}
	return Rule{Symbols: syms, Cond: c, Deps: d}
}

var testNow = time.Date(2026, 11, 20, 0, 0, 0, 0, time.UTC)

func TestRemoteIndicator(t *testing.T) {
	fc := marketdatatest.NewClient()
	fc.Series["BTC/USD|1day"] = dailyCandles("BTC/USD", 1, 2, 3, 4)
	fc.Indicators["BTC/USD|adx|1day"] = points("adx", map[string]float64{"adx": 10}, map[string]float64{"adx": 30}, map[string]float64{"adx": 20}, map[string]float64{"adx": 40})
	fc.Indicators["BTC/USD|stoch|1day"] = points("stoch", map[string]float64{"slow_k": 10, "slow_d": 5}, map[string]float64{"slow_k": 90, "slow_d": 50})
	fc.Indicators["BTC/USD|vwap|1day"] = points("vwap", map[string]float64{"vwap": 10}, map[string]float64{"vwap": 90}) // no bands without sd
	svc := NewService(nil, fc, func() time.Time { return testNow }, nil)
	ctx := context.Background()

	got, err := svc.RunRule(ctx, parseRule(t, `{"left": {"indicator": {"name": "adx", "interval": "1day", "time_period": 14}}, "op": "gt", "right": {"value": 25}}`, "BTC/USD"), 30)
	if err != nil {
		t.Fatal(err)
	}
	if g := alertSet(got); len(g) != 2 || g[0] != "BTC/USD 2026-11-02" || g[1] != "BTC/USD 2026-11-04" {
		t.Fatalf("adx alerts %v", g)
	}
	if got[0].Values["adx(time_period=14)@1day"] != 30 {
		t.Fatalf("values %v", got[0].Values)
	}

	// Several outputs and no "output": the first line.
	got, err = svc.RunRule(ctx, parseRule(t, `{"left": {"indicator": {"name": "stoch", "interval": "1day"}}, "op": "gt", "right": {"value": 80}}`, "BTC/USD"), 30)
	var ve *condition.ValidationError
	if err != nil || len(got) != 1 {
		t.Fatalf("stoch default output: %v %v", got, err)
	}
	got, err = svc.RunRule(ctx, parseRule(t, `{"left": {"indicator": {"name": "stoch", "interval": "1day", "output": "slow_k"}}, "op": "gt", "right": {"value": 80}}`, "BTC/USD"), 30)
	if err != nil || len(got) != 1 {
		t.Fatalf("stoch slow_k: %v %v", got, err)
	}
	_, err = svc.RunRule(ctx, parseRule(t, `{"left": {"indicator": {"name": "vwap", "interval": "1day", "output": "vwap_upper"}}, "op": "gt", "right": {"value": 80}}`, "BTC/USD"), 30)
	if !errors.As(err, &ve) || !strings.Contains(ve.Reason, `no output "vwap_upper"`) {
		t.Fatalf("bad output: %v", err)
	}
	// The API rejecting the indicator (ErrNoData from the fake) is the rule's fault: 400.
	_, err = svc.RunRule(ctx, parseRule(t, `{"left": {"indicator": {"name": "willr", "interval": "1day"}}, "op": "gt", "right": {"value": 1}}`, "BTC/USD"), 30)
	if !errors.As(err, &ve) || !strings.Contains(ve.Reason, "Twelve Data rejected indicator willr") {
		t.Fatalf("rejected: %v", err)
	}
}

type statusErr int

func (s statusErr) Error() string   { return "status " + http.StatusText(int(s)) }
func (s statusErr) StatusCode() int { return int(s) }

func TestServiceErrors(t *testing.T) {
	ctx := context.Background()
	price := `{"left": {"price": {}}, "op": "gt", "right": {"value": 1}}`
	fc := marketdatatest.NewClient()
	svc := NewService(nil, fc, func() time.Time { return testNow }, nil)
	var ve *condition.ValidationError
	var ue *UnavailableError

	if _, err := svc.RunRule(ctx, parseRule(t, price, "NOPE"), 30); !errors.As(err, &ve) {
		t.Fatalf("unknown symbol: %v", err)
	}
	fc.Err = errors.New("connection reset")
	if _, err := svc.RunRule(ctx, parseRule(t, price, "AAPL"), 30); !errors.As(err, &ue) || !strings.HasSuffix(err.Error(), "; retry") {
		t.Fatalf("transient: %v", err)
	}
	fc.Err = statusErr(http.StatusTooManyRequests)
	if _, err := svc.RunRule(ctx, parseRule(t, price, "AAPL"), 30); !errors.As(err, &ue) {
		t.Fatalf("429: %v", err)
	}
	fc.Err = statusErr(http.StatusBadRequest)
	if _, err := svc.RunRule(ctx, parseRule(t, price, "AAPL"), 30); !errors.As(err, &ve) {
		t.Fatalf("400 from API: %v", err)
	}
	fc.Err = nil
	if _, err := svc.RunRule(ctx, parseRule(t, `{"left": {"indicator": {"name": "rsi", "interval": "5min"}}, "op": "lt", "right": {"value": 30}}`, "AAPL"), 30); !errors.As(err, &ve) || !strings.Contains(ve.Reason, "intraday interval 5min") {
		t.Fatalf("stream rule: %v", err)
	}
	// Endpoint fetch failure → 503 (never a silent "no alerts").
	fl := &flakyEndpoint{Client: marketdatatest.NewClient()}
	fl.Series["AAPL|1day"] = dailyCandles("AAPL", 1, 2)
	svc2 := NewService(nil, fl, func() time.Time { return testNow }, nil)
	if _, err := svc2.RunRule(ctx, parseRule(t, `{"left": {"field": "statistics.a.b"}, "op": "gt", "right": {"value": 1}}`, "AAPL"), 30); !errors.As(err, &ue) {
		t.Fatalf("endpoint failure: %v", err)
	}
}

type flakyEndpoint struct{ *marketdatatest.Client }

func (f *flakyEndpoint) Endpoint(context.Context, marketdata.Priority, string, string) (json.RawMessage, error) {
	return nil, errors.New("timeout")
}

func TestMultiSymbolOrderAndDays(t *testing.T) {
	fc := marketdatatest.NewClient()
	fc.Series["MSFT|1day"] = dailyCandles("MSFT", 0, 2, 0, 2)
	fc.Series["AAPL|1day"] = dailyCandles("AAPL", 0, 2, 0, 2)
	svc := NewService(nil, fc, func() time.Time { return testNow }, nil)
	r := parseRule(t, `{"left": {"price": {}}, "op": "crosses_above", "right": {"value": 1}}`, "MSFT", "AAPL")
	got, err := svc.RunRule(context.Background(), r, 30)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"MSFT 2026-11-02", "AAPL 2026-11-02", "MSFT 2026-11-04", "AAPL 2026-11-04"}
	for i, a := range got {
		if a.Symbol+" "+a.TriggeredAt != want[i] {
			t.Fatalf("order %v", got)
		}
	}
	got, _ = svc.RunRule(context.Background(), r, 1)
	if len(got) != 2 || got[0].TriggeredAt != "2026-11-04" {
		t.Fatalf("days=1: %v", got)
	}
}

func TestController(t *testing.T) {
	gin.SetMode(gin.TestMode)
	fc := marketdatatest.NewClient()
	fc.Series["AAPL|1day"] = dailyCandles("AAPL", 0, 2)
	rules := RuleGetterFunc(func(_ context.Context, userID, ruleID string) (Rule, error) {
		if userID != "u1" || ruleID != "r1" {
			return Rule{}, ErrRuleNotFound
		}
		return parseRule(t, `{"left": {"price": {}}, "op": "gt", "right": {"value": 1}}`, "AAPL"), nil
	})
	r := gin.New()
	RegisterRoutes(r, NewService(rules, fc, func() time.Time { return testNow }, nil))
	cases := []struct {
		url    string
		status int
		body   string
	}{
		{"/users/u1/rules/r1/backtest?days=30", 200, `{"alerts":[{"symbol":"AAPL","triggered_at":"2026-11-02","values":{"price":2}}]}`},
		{"/users/u1/rules/r1/backtest", 200, `"triggered_at":"2026-11-02"`},
		{"/users/u2/rules/r1/backtest", 404, `{"error":"rule r1 not found for user u2"}`},
		{"/users/u1/rules/r1/backtest?days=abc", 400, `{"error":"days: must be an integer between 1 and 400, got \"abc\""}`},
		{"/users/u1/rules/r1/backtest?days=0", 400, `"error"`},
	}
	for _, c := range cases {
		w := httptest.NewRecorder()
		r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, c.url, nil))
		if w.Code != c.status || !strings.Contains(w.Body.String(), c.body) {
			t.Errorf("%s: %d %s", c.url, w.Code, w.Body.String())
		}
	}
	fc.Series["AAPL|1day"] = dailyCandles("AAPL", 0, 0)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/users/u1/rules/r1/backtest", nil))
	if w.Body.String() != `{"alerts":[]}` {
		t.Errorf("empty: %s", w.Body.String())
	}
}
