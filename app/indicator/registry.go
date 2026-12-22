package indicator

import (
	"fmt"
	"math"
	"sort"
)

// Calculator turns a stream of closes into indicator values.
type Calculator interface {
	// Push consumes the next closed bar's close. It returns one value per output (in
	// Def.Outputs order, or one value for single-output indicators) and ok=false until the
	// indicator has its lookback. The returned slice may be reused by the next Push.
	Push(close float64) (vals []float64, ok bool)
}

// ParamDef is one numeric parameter of a local indicator. Names follow the Twelve Data API.
type ParamDef struct {
	Name     string
	Default  float64
	Min, Max float64 // inclusive
	Int      bool
}

// Def is a locally computed indicator. Adding an indicator is one Def in defs plus its file.
type Def struct {
	Name    string
	Params  []ParamDef
	Fixed   map[string]string // string params accepted only with this value (e.g. series_type=close)
	Outputs []string          // nil for single-output; names are Twelve Data's response fields
	Default string            // default output for multi-output indicators
	Check   func(p map[string]float64) error
	New     func(p map[string]float64) Calculator
}

// Param returns the definition of a numeric parameter.
func (d Def) Param(name string) (ParamDef, bool) {
	for _, p := range d.Params {
		if p.Name == name {
			return p, true
		}
	}
	return ParamDef{}, false
}

// ParamNames lists every accepted parameter name, numeric and fixed, sorted.
func (d Def) ParamNames() []string {
	var out []string
	for _, p := range d.Params {
		out = append(out, p.Name)
	}
	for k := range d.Fixed {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// supports reports whether every given parameter is one the calculator takes, within its range.
func (d Def) supports(params map[string]float64) bool {
	for k, x := range params {
		if p, ok := d.Param(k); !ok || x < p.Min || x > p.Max || (p.Int && x != math.Trunc(x)) {
			return false
		}
	}
	return true
}

func (d Def) outputIndex(o string) int {
	for i, x := range d.Outputs {
		if x == o {
			return i
		}
	}
	return -1
}

var defs = map[string]Def{
	"sma": {Name: "sma", Params: []ParamDef{period(9, 1, 400)}, Fixed: closeOnly,
		New: func(p map[string]float64) Calculator { return newSMA(int(p["time_period"])) }},
	"ema": {Name: "ema", Params: []ParamDef{period(9, 1, 200)}, Fixed: closeOnly,
		New: func(p map[string]float64) Calculator { return newEMACalc(int(p["time_period"])) }},
	"rsi": {Name: "rsi", Params: []ParamDef{period(14, 2, 100)}, Fixed: closeOnly,
		New: func(p map[string]float64) Calculator { return newRSI(int(p["time_period"])) }},
	"roc": {Name: "roc", Params: []ParamDef{period(9, 1, 400)}, Fixed: closeOnly,
		New: func(p map[string]float64) Calculator { return newROC(int(p["time_period"])) }},
	"macd": {Name: "macd",
		Params: []ParamDef{
			{Name: "fast_period", Default: 12, Min: 2, Max: 100, Int: true},
			{Name: "slow_period", Default: 26, Min: 2, Max: 100, Int: true},
			{Name: "signal_period", Default: 9, Min: 1, Max: 50, Int: true},
		},
		Fixed:   closeOnly,
		Outputs: []string{"macd", "macd_signal", "macd_hist"}, Default: "macd",
		Check: func(p map[string]float64) error {
			if p["fast_period"] >= p["slow_period"] {
				return fmt.Errorf("fast_period (%g) must be less than slow_period (%g)", p["fast_period"], p["slow_period"])
			}
			return nil
		},
		New: func(p map[string]float64) Calculator {
			return newMACD(int(p["fast_period"]), int(p["slow_period"]), int(p["signal_period"]))
		}},
	"bbands": {Name: "bbands",
		Params:  []ParamDef{period(20, 2, 400), {Name: "sd", Default: 2, Min: 0.01, Max: 10}},
		Fixed:   map[string]string{"series_type": "close", "ma_type": "SMA"},
		Outputs: []string{"upper_band", "middle_band", "lower_band"}, Default: "upper_band",
		New: func(p map[string]float64) Calculator { return newBBands(int(p["time_period"]), p["sd"]) }},
}

var closeOnly = map[string]string{"series_type": "close"}

func period(def, lo, hi float64) ParamDef {
	return ParamDef{Name: "time_period", Default: def, Min: lo, Max: hi, Int: true}
}

// Lookup returns the definition of a local indicator.
func Lookup(name string) (Def, bool) {
	d, ok := defs[name]
	return d, ok
}

// Names lists the local indicators, sorted.
func Names() []string {
	out := make([]string, 0, len(defs))
	for k := range defs {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// New builds a calculator for a normalized local spec.
func New(s Spec) (Calculator, error) {
	d, ok := defs[s.Name]
	if !ok {
		return nil, fmt.Errorf("indicator %q is not computed locally", s.Name)
	}
	return d.New(s.Params), nil
}
