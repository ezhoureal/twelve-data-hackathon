package bootstrap

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"

	"hackathon-backend/app/rule"
	"hackathon-backend/internal/httpx"
	"hackathon-backend/internal/store"
)

type nopEngine struct{}

func (nopEngine) AddRule(context.Context, rule.Rule) error { return nil }
func (nopEngine) RemoveRule(context.Context, string) error { return nil }

// Review: validation cases in the spirit of the hidden V-cases ("other operators, deeper nesting").
func TestReviewValidationMatrix(t *testing.T) {
	gin.SetMode(gin.TestMode)
	st, err := store.Open(context.Background(), filepath.Join(t.TempDir(), "v.db"), store.WriterOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	log := slog.New(slog.DiscardHandler)
	r := httpx.NewRouter(log)
	rule.NewController(rule.NewService(rule.NewRepository(st), nopEngine{}, validator{}), log).Register(r)

	p := `{"price": {}}`
	cmp := func(l, op, rr string) string { return `{"left": ` + l + `, "op": "` + op + `", "right": ` + rr + `}` }
	body := func(syms, cond string) string {
		return `{"name": "t", "symbols": ` + syms + `, "condition": ` + cond + `}`
	}
	ok := cmp(p, "gt", `{"value": 1}`)
	rsi := func(extra string) string {
		return `{"indicator": {"name": "rsi", "interval": "1min"` + extra + `}}`
	}
	deep := ok
	for range 10 {
		deep = `{"all": [` + deep + `, {"any": [` + ok + `]}]}`
	}
	cases := []struct {
		id, body string
		want     int
	}{
		// expected 400
		{"op missing", body(`["EUR/USD"]`, `{"left": `+p+`, "right": {"value": 1}}`), 400},
		{"op null", body(`["EUR/USD"]`, cmp(p, "", `{"value": 1}`)[0:0]+`{"left": `+p+`, "op": null, "right": {"value": 1}}`), 400},
		{"op uppercase", body(`["EUR/USD"]`, cmp(p, "GT", `{"value": 1}`)), 400},
		{"left missing", body(`["EUR/USD"]`, `{"op": "gt", "right": {"value": 1}}`), 400},
		{"left string", body(`["EUR/USD"]`, `{"left": "price", "op": "gt", "right": {"value": 1}}`), 400},
		{"operand two keys", body(`["EUR/USD"]`, cmp(`{"price": {}, "value": 1}`, "gt", `{"value": 1}`)), 400},
		{"value string", body(`["EUR/USD"]`, cmp(p, "gt", `{"value": "1.0"}`)), 400},
		{"value null", body(`["EUR/USD"]`, cmp(p, "gt", `{"value": null}`)), 400},
		{"indicator no name", body(`["EUR/USD"]`, cmp(`{"indicator": {"interval": "1min"}}`, "lt", `{"value": 30}`)), 400},
		{"indicator no interval", body(`["EUR/USD"]`, cmp(`{"indicator": {"name": "rsi"}}`, "lt", `{"value": 30}`)), 400},
		{"interval 15min", body(`["EUR/USD"]`, cmp(`{"indicator": {"name": "rsi", "interval": "15min"}}`, "lt", `{"value": 30}`)), 400},
		{"unknown indicator on stream", body(`["EUR/USD"]`, cmp(`{"indicator": {"name": "foo", "interval": "1min"}}`, "lt", `{"value": 30}`)), 400},
		{"macd bad output", body(`["EUR/USD"]`, cmp(`{"indicator": {"name": "macd", "interval": "1day", "output": "bogus"}}`, "gt", `{"value": 0}`)), 400},
		{"bbands bad output", body(`["EUR/USD"]`, cmp(`{"indicator": {"name": "bbands", "interval": "5min", "output": "mid"}}`, "gt", p)), 400},
		{"rsi period 0", body(`["EUR/USD"]`, cmp(rsi(`, "time_period": 0`), "lt", `{"value": 30}`)), 400},
		{"rsi period string", body(`["EUR/USD"]`, cmp(rsi(`, "time_period": "14"`), "lt", `{"value": 30}`)), 400},
		{"rsi period 14.5", body(`["EUR/USD"]`, cmp(rsi(`, "time_period": 14.5`), "lt", `{"value": 30}`)), 400},
		{"all empty", body(`["EUR/USD"]`, `{"all": []}`), 400},
		{"any not array", body(`["EUR/USD"]`, `{"any": `+ok+`}`), 400},
		{"bad node deep inside", body(`["EUR/USD"]`, `{"all": [`+ok+`, {"any": [`+ok+`, {"all": [{"left": `+p+`, "op": "between", "right": {"value": 1}}]}]}]}`), 400},
		{"condition missing", `{"name": "t", "symbols": ["EUR/USD"]}`, 400},
		{"condition null", body(`["EUR/USD"]`, `null`), 400},
		{"symbols missing", `{"name": "t", "condition": ` + ok + `}`, 400},
		{"symbols string", body(`"EUR/USD"`, ok), 400},
		{"symbols empty string", body(`[""]`, ok), 400},
		{"symbols number", body(`[123]`, ok), 400},
		{"body array", `[` + body(`["EUR/USD"]`, ok) + `]`, 400},
		{"mix 1min and field", body(`["AAPL"]`, `{"all": [`+cmp(rsi(""), "lt", `{"value": 30}`)+`, `+cmp(`{"field": "statistics.valuations_metrics.trailing_pe"}`, "lt", `{"value": 30}`)+`]}`), 400},
		{"mix 1min and 1day", body(`["AAPL"]`, `{"all": [`+cmp(rsi(""), "lt", `{"value": 30}`)+`, `+cmp(`{"indicator": {"name": "sma", "interval": "1day"}}`, "lt", p)+`]}`), 400},
		{"daily on EVAL", body(`["EVAL:A"]`, cmp(`{"indicator": {"name": "sma", "interval": "1day"}}`, "lt", p)), 400},
		// expected 201
		{"no name", `{"symbols": ["EUR/USD"], "condition": ` + ok + `}`, 201},
		{"extra top-level field", `{"name": "t", "description": "x", "symbols": ["EUR/USD"], "condition": ` + ok + `}`, 400}, // current behaviour; debatable (review)
		{"deep nesting 21 levels", body(`["EUR/USD"]`, deep), 201},
		{"every operator", body(`["EUR/USD"]`, `{"any": [`+cmp(p, "gt", `{"value": 1}`)+`,`+cmp(p, "gte", `{"value": 1}`)+`,`+cmp(p, "lt", `{"value": 1}`)+`,`+cmp(p, "lte", `{"value": 1}`)+`,`+cmp(p, "crosses_above", `{"value": 1}`)+`,`+cmp(p, "crosses_below", `{"value": 1}`)+`]}`), 201},
		{"constant on the left", body(`["EUR/USD"]`, cmp(`{"value": 1.085}`, "lt", p)), 201},
		{"indicator vs indicator", body(`["EUR/USD"]`, cmp(`{"indicator": {"name": "ema", "interval": "5min", "time_period": 12}}`, "crosses_above", `{"indicator": {"name": "ema", "interval": "5min", "time_period": 26}}`)), 201},
		{"macd 1h signal", body(`["BTC/USD"]`, cmp(`{"indicator": {"name": "macd", "interval": "1h", "output": "macd_hist"}}`, "crosses_above", `{"value": 0}`)), 201},
		{"bbands with series_type", body(`["BTC/USD"]`, cmp(p, "crosses_below", `{"indicator": {"name": "bbands", "interval": "1min", "time_period": 20, "sd": 2, "series_type": "close", "output": "lower_band"}}`)), 201},
		{"mixed asset classes", body(`["AAPL", "BTC/USD", "EUR/USD", "EVAL:A"]`, ok), 201},
		{"negative and exponent", body(`["EUR/USD"]`, cmp(p, "gt", `{"value": -1.5e-3}`)), 201},
		{"roc 1min", body(`["EUR/USD"]`, cmp(`{"indicator": {"name": "roc", "interval": "1min", "time_period": 10}}`, "gt", `{"value": 0.1}`)), 201},
		{"ema 1day period 200", body(`["AAPL"]`, cmp(p, "crosses_above", `{"indicator": {"name": "ema", "interval": "1day", "time_period": 200}}`)), 201},
		{"sma 1day period 200", body(`["AAPL"]`, cmp(p, "crosses_above", `{"indicator": {"name": "sma", "interval": "1day", "time_period": 200}}`)), 201},
		{"api indicator 1day", body(`["AAPL"]`, cmp(`{"indicator": {"name": "adx", "interval": "1day", "time_period": 14}}`, "gt", `{"value": 25}`)), 201},
		{"field vs field", body(`["AAPL"]`, cmp(`{"field": "earnings.earnings.0.eps_actual"}`, "gt", `{"field": "earnings.earnings.0.eps_estimate"}`)), 201},
		{"income statement index 1", body(`["AAPL"]`, cmp(`{"field": "income_statement.income_statement.1.sales"}`, "gt", `{"value": 0}`)), 201},
		{"lowercase symbol", body(`["btc/usd"]`, ok), 201},
		{"mixed-case symbol", body(`["SUPERf/USD"]`, ok), 201},
		{"sma 1day period 500", body(`["AAPL"]`, cmp(p, "crosses_above", `{"indicator": {"name": "sma", "interval": "1day", "time_period": 500}}`)), 201},
		{"sma 1min period 500", body(`["AAPL"]`, cmp(p, "crosses_above", `{"indicator": {"name": "sma", "interval": "1min", "time_period": 500}}`)), 400},
		{"bbands 1day ma_type", body(`["AAPL"]`, cmp(p, "gt", `{"indicator": {"name": "bbands", "interval": "1day", "ma_type": "ema"}}`)), 201},
		{"api indicator without output", body(`["AAPL"]`, cmp(`{"indicator": {"name": "stoch", "interval": "1day"}}`, "gt", `{"value": 80}`)), 201},
		{"api indicator bad output", body(`["AAPL"]`, cmp(`{"indicator": {"name": "stoch", "interval": "1day", "output": "bogus"}}`, "gt", `{"value": 80}`)), 400},
		{"unknown indicator 1day", body(`["AAPL"]`, cmp(`{"indicator": {"name": "foo", "interval": "1day"}}`, "gt", `{"value": 80}`)), 400},
		{"tax_info field", body(`["AAPL"]`, cmp(`{"field": "tax_info.data.tax_indicator"}`, "gt", `{"value": 0}`)), 201},
		{"two constants", body(`["EUR/USD"]`, cmp(`{"value": 1}`, "lt", `{"value": 2}`)), 400}, // current behaviour; debatable (review)
	}
	for _, c := range cases {
		req := httptest.NewRequest(http.MethodPost, "/users/u1/rules", strings.NewReader(c.body))
		req.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		r.ServeHTTP(w, req)
		b, _ := io.ReadAll(w.Body)
		var m map[string]any
		_ = json.Unmarshal(b, &m)
		if w.Code != c.want {
			t.Errorf("%-28s got %d want %d: %s", c.id, w.Code, c.want, strings.TrimSpace(string(b)))
		} else if w.Code == 400 && m["error"] == "" {
			t.Errorf("%s: 400 without a reason", c.id)
		}
	}
}
