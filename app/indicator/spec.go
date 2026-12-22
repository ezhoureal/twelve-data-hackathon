// Package indicator holds the indicator registry, the six locally computed calculators
// (sma, ema, rsi, macd, bbands, roc) and the per-(symbol, interval) Bank that feeds them.
package indicator

import (
	"sort"
	"strconv"
	"strings"

	"hackathon-backend/app/marketdata"
)

// Depth is the warm-up depth and the history ring capacity (D6).
const Depth = 500

// Spec identifies one indicator value: name, interval, normalized params and, for
// multi-output indicators, which output.
//
// For local indicators Params holds every numeric parameter with defaults applied. For
// API indicators (ruling L11) Params and Text hold exactly what the rule gave. Output is "" for
// single-output indicators and always set for multi-output ones.
type Spec struct {
	Name     string
	Interval marketdata.Interval
	Params   map[string]float64
	Text     map[string]string // string and bool parameters; API indicators only
	Output   string
}

// Local reports whether the indicator is computed by this package rather than fetched from the
// Twelve Data indicator endpoint. One of the local six with settings its calculator does not
// support (a longer period than the history holds, another ma_type) is fetched.
func (s Spec) Local() bool {
	d, ok := defs[s.Name]
	return ok && len(s.Text) == 0 && d.supports(s.Params)
}

// Query returns the parameters as Twelve Data query values.
func (s Spec) Query() map[string]string {
	out := make(map[string]string, len(s.Params)+len(s.Text))
	for k, v := range s.Params {
		out[k] = strconv.FormatFloat(v, 'f', -1, 64)
	}
	for k, v := range s.Text {
		out[k] = v
	}
	return out
}

// CalcKey identifies the calculator (all outputs), e.g. "macd(fast_period=12,signal_period=9,slow_period=26)@5min".
// Params are sorted, so the key is stable across restarts.
func (s Spec) CalcKey() string {
	var b strings.Builder
	b.WriteString(s.Name)
	b.WriteByte('(')
	names := make([]string, 0, len(s.Params)+len(s.Text))
	for k := range s.Params {
		names = append(names, k)
	}
	for k := range s.Text {
		names = append(names, k)
	}
	sort.Strings(names)
	for i, k := range names {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(k)
		b.WriteByte('=')
		if t, ok := s.Text[k]; ok {
			b.WriteString(t)
			continue
		}
		b.WriteString(strconv.FormatFloat(s.Params[k], 'g', -1, 64))
	}
	b.WriteString(")@")
	b.WriteString(string(s.Interval))
	return b.String()
}

// Key identifies one value in a condition.Snapshot: CalcKey plus "."+Output when set.
// It is also the label of the value in an alert's "values".
func (s Spec) Key() string {
	if s.Output == "" {
		return s.CalcKey()
	}
	return s.CalcKey() + "." + s.Output
}

// outputKey is the snapshot key of output i of a calculator.
func outputKey(calcKey string, d Def, i int) string {
	if len(d.Outputs) == 0 {
		return calcKey
	}
	return calcKey + "." + d.Outputs[i]
}
