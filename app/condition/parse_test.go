package condition

import (
	"encoding/json"
	"errors"
	"os"
	"reflect"
	"strings"
	"testing"

	"hackathon-backend/app/marketdata"
)

func TestParsePublicValidationCases(t *testing.T) {
	raw, err := os.ReadFile("../../evals/public_cases.json")
	if err != nil {
		t.Fatal(err)
	}
	var f struct {
		Validation []struct {
			ID     string `json:"id"`
			Status int    `json:"expect_status"`
			Body   struct {
				Condition json.RawMessage `json:"condition"`
			} `json:"body"`
		} `json:"validation"`
	}
	if err := json.Unmarshal(raw, &f); err != nil {
		t.Fatal(err)
	}
	// Condition-level outcome per case; V05 (symbols) and V06 (broken body) are the rule service's.
	want := map[string]string{
		"V01": "condition.indicator.interval", // path inside left is checked below
		"V02": "condition.op",
		"V03": "condition.left",
		"V04": "condition.right",
		"V07": "",
		"V08": "",
	}
	for _, c := range f.Validation {
		wantField, ok := want[c.ID]
		if !ok {
			continue
		}
		_, _, err := Parse(c.Body.Condition)
		if wantField == "" {
			if err != nil {
				t.Errorf("%s: unexpected error %v", c.ID, err)
			}
			continue
		}
		var ve *ValidationError
		if !errors.As(err, &ve) {
			t.Errorf("%s: want ValidationError, got %v", c.ID, err)
			continue
		}
		if c.ID == "V01" {
			wantField = "condition.left.indicator.interval"
		}
		if ve.Field != wantField {
			t.Errorf("%s: field %q, want %q (%v)", c.ID, ve.Field, wantField, ve)
		}
	}
}

func TestParseErrors(t *testing.T) {
	cases := []struct {
		name, cond, field, msg string
	}{
		{"empty", ``, "condition", "missing"},
		{"null", `null`, "condition", "missing"},
		{"broken", `{"left":`, "condition", "invalid JSON"},
		{"not object", `[1]`, "condition", "must be an object"},
		{"empty object", `{}`, "condition", `expected "all", "any"`},
		{"unknown key", `{"lefft": {"price": {}}, "op": "gt", "right": {"value": 1}}`, "condition.lefft", "unknown key"},
		{"all and cmp", `{"all": [], "op": "gt"}`, "condition", "not several"},
		{"all and any", `{"all": [], "any": []}`, "condition", "not several"},
		{"empty all", `{"all": []}`, "condition.all", "non-empty array"},
		{"all not array", `{"any": {}}`, "condition.any", "non-empty array"},
		{"missing left", `{"op": "gt", "right": {"value": 1}}`, "condition.left", "missing"},
		{"missing op", `{"left": {"price": {}}, "right": {"value": 1}}`, "condition.op", "missing"},
		{"unknown op", `{"left": {"price": {}}, "op": "between", "right": {"value": 1}}`, "condition.op", `unknown operator "between"; supported: gt, gte, lt, lte, crosses_above, crosses_below`},
		{"op not string", `{"left": {"price": {}}, "op": 3, "right": {"value": 1}}`, "condition.op", "unknown operator 3"},
		{"two keys", `{"left": {"price": {}, "value": 1}, "op": "gt", "right": {"value": 1}}`, "condition.left", "exactly one of"},
		{"unknown operand", `{"left": {"vibes": {}}, "op": "gt", "right": {"value": 1}}`, "condition.left", `unknown operand "vibes"`},
		{"value string", `{"left": {"price": {}}, "op": "gt", "right": {"value": "1"}}`, "condition.right.value", "finite number"},
		{"price not empty", `{"left": {"price": {"x": 1}}, "op": "gt", "right": {"value": 1}}`, "condition.left.price", "empty object"},
		{"price true", `{"left": {"price": true}, "op": "gt", "right": {"value": 1}}`, "condition.left.price", "empty object"},
		{"two constants", `{"left": {"value": 1}, "op": "gt", "right": {"value": 2}}`, "condition", "two constants"},
		{"no name", `{"left": {"indicator": {"interval": "1day"}}, "op": "gt", "right": {"value": 1}}`, "condition.left.indicator.name", "missing"},
		{"no interval", `{"left": {"indicator": {"name": "rsi"}}, "op": "gt", "right": {"value": 1}}`, "condition.left.indicator.interval", "missing; supported: 1min, 5min, 1h, 1day"},
		{"bad interval", `{"left": {"indicator": {"name": "rsi", "interval": "13min"}}, "op": "gt", "right": {"value": 1}}`, "condition.left.indicator.interval", `unsupported interval "13min"`},
		{"unknown param", `{"left": {"indicator": {"name": "rsi", "interval": "5min", "period": 3}}, "op": "gt", "right": {"value": 1}}`, "condition.left.indicator.period", "allowed: series_type, time_period"},
		{"fractional period", `{"left": {"indicator": {"name": "rsi", "interval": "5min", "time_period": 14.5}}, "op": "gt", "right": {"value": 1}}`, "condition.left.indicator.time_period", "integer between 2 and 100, got 14.5"},
		{"period range", `{"left": {"indicator": {"name": "sma", "interval": "5min", "time_period": 0}}, "op": "gt", "right": {"value": 1}}`, "condition.left.indicator.time_period", "between 1 and 400"},
		{"series_type", `{"left": {"indicator": {"name": "sma", "interval": "5min", "series_type": "open"}}, "op": "gt", "right": {"value": 1}}`, "condition.left.indicator.series_type", `only "close"`},
		{"bad output", `{"left": {"indicator": {"name": "macd", "interval": "5min", "output": "x"}}, "op": "gt", "right": {"value": 1}}`, "condition.left.indicator.output", "macd has outputs macd, macd_signal, macd_hist"},
		{"single output", `{"left": {"indicator": {"name": "rsi", "interval": "5min", "output": "x"}}, "op": "gt", "right": {"value": 1}}`, "condition.left.indicator.output", "single output"},
		{"fast slow", `{"left": {"indicator": {"name": "macd", "interval": "5min", "fast_period": 26, "slow_period": 12}}, "op": "gt", "right": {"value": 1}}`, "condition.left.indicator", "fast_period (26) must be less than slow_period (12)"},
		{"remote intraday", `{"left": {"indicator": {"name": "stoch", "interval": "5min"}}, "op": "gt", "right": {"value": 1}}`, "condition.left.indicator.name", `"stoch" is not available on 5min`},
		{"remote bad name", `{"left": {"indicator": {"name": "Stoch!", "interval": "1day"}}, "op": "gt", "right": {"value": 1}}`, "condition.left.indicator.name", `unknown indicator "stoch!"; supported on 1day: acos`},
		{"remote string param", `{"left": {"indicator": {"name": "adx", "interval": "1day", "series_type": "open"}}, "op": "gt", "right": {"value": 1}}`, "condition.left.indicator.series_type", "unknown parameter for adx; allowed: time_period"},
		{"remote bad output", `{"left": {"indicator": {"name": "stoch", "interval": "1day", "output": "x"}}, "op": "gt", "right": {"value": 1}}`, "condition.left.indicator.output", "stoch has outputs slow_k, slow_d"},
		{"remote single output", `{"left": {"indicator": {"name": "adx", "interval": "1day", "output": "x"}}, "op": "gt", "right": {"value": 1}}`, "condition.left.indicator.output", "single output, adx"},
		{"remote bad enum", `{"left": {"indicator": {"name": "bbands", "interval": "1day", "ma_type": "FOO"}}, "op": "gt", "right": {"value": 1}}`, "condition.left.indicator.ma_type", "one of SMA, EMA"},
		{"remote number as text", `{"left": {"indicator": {"name": "adx", "interval": "1day", "time_period": "14"}}, "op": "gt", "right": {"value": 1}}`, "condition.left.indicator.time_period", "an integer between 1 and 5000"},
		{"daily fast slow", `{"left": {"indicator": {"name": "macd", "interval": "1day", "fast_period": 300}}, "op": "gt", "right": {"value": 1}}`, "condition.left.indicator", "must be less than slow_period (26)"},
		{"daily period 0", `{"left": {"indicator": {"name": "rsi", "interval": "1day", "time_period": 0}}, "op": "gt", "right": {"value": 1}}`, "condition.left.indicator.time_period", "between 1 and 5000"},
		{"field syntax", `{"left": {"field": "statistics"}, "op": "gt", "right": {"value": 1}}`, "condition.left.field", `expected "endpoint.path"`},
		{"field empty seg", `{"left": {"field": "statistics..pe"}, "op": "gt", "right": {"value": 1}}`, "condition.left.field", `expected "endpoint.path"`},
		{"field endpoint", `{"left": {"field": "statistcs.pe"}, "op": "gt", "right": {"value": 1}}`, "condition.left.field", `unknown endpoint "statistcs"`},
		{"mixed modes", `{"all": [{"left": {"indicator": {"name": "rsi", "interval": "5min"}}, "op": "lt", "right": {"value": 30}}, {"left": {"field": "statistics.a.b"}, "op": "gt", "right": {"value": 1}}]}`, "condition", "mixes intraday interval 5min with daily data"},
		{"mixed 1day", `{"left": {"indicator": {"name": "sma", "interval": "1day"}}, "op": "lt", "right": {"indicator": {"name": "sma", "interval": "1h"}}}`, "condition", "mixes intraday interval 1h"},
		{"nested path", `{"all": [{"any": [{"left": {"price": {}}, "op": "gt", "right": {"value": 1}}, {"left": {"price": {}}, "op": "gt"}]}]}`, "condition.all[0].any[1].right", "missing"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, _, err := Parse(json.RawMessage(c.cond))
			var ve *ValidationError
			if !errors.As(err, &ve) {
				t.Fatalf("want ValidationError, got %v", err)
			}
			if ve.Field != c.field || !strings.Contains(ve.Reason, c.msg) {
				t.Fatalf("got %q, want field %q containing %q", ve.Error(), c.field, c.msg)
			}
		})
	}
}

func TestParseLimits(t *testing.T) {
	deep := `{"left": {"price": {}}, "op": "gt", "right": {"value": 1}}`
	for range MaxDepth {
		deep = `{"all": [` + deep + `]}`
	}
	if _, _, err := Parse(json.RawMessage(deep)); err == nil || !strings.Contains(err.Error(), "too deep") {
		t.Fatalf("depth: %v", err)
	}
	leaf := `{"left": {"price": {}}, "op": "gt", "right": {"value": 1}}`
	wide := `{"any": [` + strings.Repeat(leaf+",", MaxNodes) + leaf + `]}`
	if _, _, err := Parse(json.RawMessage(wide)); err == nil || !strings.Contains(err.Error(), "too large") {
		t.Fatalf("size: %v", err)
	}
}

func TestDeps(t *testing.T) {
	cases := []struct {
		name      string
		cond      string
		mode      Mode
		backtest  bool
		price     bool
		keys      []string
		fields    []string
		endpoints []string
		remote    int
	}{
		{"price only is stream and backtestable", `{"left": {"price": {}}, "op": "gt", "right": {"value": 1}}`, ModeStream, true, true, nil, nil, nil, 0},
		{"intraday indicator", `{"left": {"indicator": {"name": "rsi", "interval": "5min"}}, "op": "lt", "right": {"value": 30}}`, ModeStream, false, false, []string{"rsi(time_period=14)@5min"}, nil, nil, 0},
		{"daily indicator, defaults deduped", `{"all": [
			{"left": {"indicator": {"name": "rsi", "interval": "1day"}}, "op": "lt", "right": {"value": 30}},
			{"left": {"indicator": {"name": "rsi", "interval": "1day", "time_period": 14.0}}, "op": "gt", "right": {"value": 10}},
			{"left": {"indicator": {"name": "macd", "interval": "1day", "output": "macd_signal"}}, "op": "gt", "right": {"indicator": {"name": "macd", "interval": "1day"}}}]}`,
			ModeDaily, true, false, []string{
				"macd(fast_period=12,signal_period=9,slow_period=26)@1day.macd",
				"macd(fast_period=12,signal_period=9,slow_period=26)@1day.macd_signal",
				"rsi(time_period=14)@1day",
			}, nil, nil, 0},
		{"field is daily", `{"left": {"field": "earnings.earnings.0.eps_actual"}, "op": "gt", "right": {"field": "earnings.earnings.0.eps_estimate"}}`, ModeDaily, true, false, nil,
			[]string{"earnings.earnings.0.eps_actual", "earnings.earnings.0.eps_estimate"}, []string{"earnings"}, 0},
		{"remote daily indicator", `{"left": {"indicator": {"name": "adx", "interval": "1day", "time_period": 20}}, "op": "gt", "right": {"value": 25}}`, ModeDaily, true, false, []string{"adx(time_period=20)@1day"}, nil, nil, 1},
		{"remote output defaults to the first line", `{"left": {"indicator": {"name": "stoch", "interval": "1day"}}, "op": "gt", "right": {"indicator": {"name": "STOCH", "interval": "1day", "output": "slow_d"}}}`, ModeDaily, true, false, []string{"stoch()@1day.slow_d", "stoch()@1day.slow_k"}, nil, nil, 2},
		{"local indicator with settings only the API has", `{"all": [
			{"left": {"price": {}}, "op": "gt", "right": {"indicator": {"name": "sma", "interval": "1day", "time_period": 500}}},
			{"left": {"price": {}}, "op": "gt", "right": {"indicator": {"name": "sma", "interval": "1day", "series_type": "CLOSE"}}},
			{"left": {"price": {}}, "op": "gt", "right": {"indicator": {"name": "bbands", "interval": "1day", "ma_type": "ema", "sd": 3}}}]}`,
			ModeDaily, true, true, []string{"bbands(ma_type=EMA,sd=3)@1day.upper_band", "sma(time_period=500)@1day", "sma(time_period=9)@1day"}, nil, nil, 2},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, d, err := Parse(json.RawMessage(c.cond))
			if err != nil {
				t.Fatal(err)
			}
			var keys []string
			for _, s := range d.Indicators {
				keys = append(keys, s.Key())
			}
			if d.Mode != c.mode || d.Backtestable() != c.backtest || d.Price != c.price ||
				!reflect.DeepEqual(keys, c.keys) || !reflect.DeepEqual(d.Fields, c.fields) ||
				!reflect.DeepEqual(d.Endpoints, c.endpoints) || len(d.Remote()) != c.remote {
				t.Fatalf("deps %+v keys %v", d, keys)
			}
			if d.Daily() != (c.mode == ModeDaily) || d.Kind() != c.mode.String() {
				t.Fatal("Daily/Kind")
			}
		})
	}
	_, d, _ := Parse(json.RawMessage(`{"left": {"indicator": {"name": "sma", "interval": "1h"}}, "op": "lt", "right": {"indicator": {"name": "ema", "interval": "1min"}}}`))
	if !reflect.DeepEqual(d.Intervals, []marketdata.Interval{marketdata.Min1, marketdata.Hour1}) {
		t.Fatalf("intervals %v", d.Intervals)
	}
}

func TestJSONSchemaListsRegistries(t *testing.T) {
	s := string(JSONSchema())
	for _, want := range append(append(OperatorNames(), OperandNames()...), "1day", "5min", "bbands", "macd_signal", "earnings") {
		if !strings.Contains(s, want) {
			t.Errorf("schema lacks %q", want)
		}
	}
	var v any
	if err := json.Unmarshal(JSONSchema(), &v); err != nil {
		t.Fatal(err)
	}
}

func TestParseNews(t *testing.T) {
	cond, d, err := Parse(json.RawMessage(`{"news":{}}`))
	if err != nil {
		t.Fatalf("Parse news: %v", err)
	}
	if d.Mode != ModeNews || !d.News() || d.Daily() || d.Kind() != "news" || d.Backtestable() {
		t.Fatalf("unexpected deps: %+v", d)
	}
	if !reflect.DeepEqual(d.Endpoints, []string{"press_releases"}) {
		t.Fatalf("Endpoints = %v", d.Endpoints)
	}
	if got := cond.Eval(nil, nil, nil, "AAPL"); got != False {
		t.Fatalf("Eval = %v, want False", got)
	}

	for _, bad := range []string{
		`{"news": true}`,
		`{"news": {"foo": 1}}`,
		`{"all": [{"news": {}}]}`,
		`{"news": {}, "all": [{"left":{"price":{}},"op":"gt","right":{"value":1}}]}`,
	} {
		if _, _, err := Parse(json.RawMessage(bad)); err == nil {
			t.Errorf("expected error for %s", bad)
		}
	}
}
