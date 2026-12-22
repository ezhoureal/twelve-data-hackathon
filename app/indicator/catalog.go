package indicator

import (
	_ "embed"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"sort"
	"strconv"
	"strings"
)

// catalog.json lists every Twelve Data indicator with its parameters and output lines, from
// GET /technical_indicators. Output names and their order are the keys of a real response, which
// the listing gets wrong in places (stochrsi answers k and d), and the first is the default line.
//
//go:embed catalog.json
var catalogJSON []byte

// maxPeriod bounds integer parameters the API gives no maximum for: it is the longest series the
// API returns.
const maxPeriod = 5000

// APIIndicator describes one Twelve Data indicator, available on 1day through its endpoint.
type APIIndicator struct {
	Outputs []string            `json:"outputs"` // first = default
	Params  map[string]APIParam `json:"params"`
}

// APIParam is one parameter of an APIIndicator.
type APIParam struct {
	Type string   `json:"type"` // int, float, bool or string
	Enum []string `json:"enum,omitempty"`
	Min  *float64 `json:"min,omitempty"`
	Max  *float64 `json:"max,omitempty"`
}

var catalog = func() map[string]APIIndicator {
	var m map[string]APIIndicator
	if err := json.Unmarshal(catalogJSON, &m); err != nil {
		panic("indicator: catalog.json: " + err.Error())
	}
	return m
}()

// LookupAPI returns the description of a Twelve Data indicator.
func LookupAPI(name string) (APIIndicator, bool) {
	a, ok := catalog[name]
	return a, ok
}

// APINames lists the Twelve Data indicators, sorted.
func APINames() []string {
	out := make([]string, 0, len(catalog))
	for k := range catalog {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// ParamNames lists the parameter names, sorted.
func (a APIIndicator) ParamNames() []string {
	out := make([]string, 0, len(a.Params))
	for k := range a.Params {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// Parse checks a JSON value (numbers as json.Number). It returns the number, or the text of a
// string or bool parameter; the error says what is allowed. The API itself ignores a value it
// does not understand and uses the default, so a mistake must be caught here.
func (p APIParam) Parse(v any) (num float64, text string, err error) {
	switch p.Type {
	case "bool":
		if b, ok := v.(bool); ok {
			return 0, strconv.FormatBool(b), nil
		}
		return 0, "", fmt.Errorf("must be true or false")
	case "string":
		s, ok := v.(string)
		if !ok || s == "" {
			return 0, "", fmt.Errorf("must be a non-empty string")
		}
		if len(p.Enum) == 0 {
			return 0, s, nil
		}
		if i := slices.IndexFunc(p.Enum, func(e string) bool { return strings.EqualFold(e, s) }); i >= 0 {
			return 0, p.Enum[i], nil
		}
		return 0, "", fmt.Errorf("must be one of %s, got %q", strings.Join(p.Enum, ", "), s)
	}
	n, isNum := v.(json.Number)
	x, perr := n.Float64()
	lo, hi := math.Inf(-1), math.Inf(1)
	if p.Min != nil {
		lo = *p.Min
	}
	if p.Max != nil {
		hi = *p.Max
	} else if p.Type == "int" {
		hi = maxPeriod
	}
	if isNum && perr == nil && x >= lo && x <= hi && (p.Type != "int" || x == math.Trunc(x)) {
		return x, "", nil
	}
	kind := "a number"
	if p.Type == "int" {
		kind = "an integer"
	}
	switch {
	case !math.IsInf(lo, -1) && !math.IsInf(hi, 1):
		return 0, "", fmt.Errorf("must be %s between %g and %g", kind, lo, hi)
	case !math.IsInf(lo, -1):
		return 0, "", fmt.Errorf("must be %s, at least %g", kind, lo)
	case !math.IsInf(hi, 1):
		return 0, "", fmt.Errorf("must be %s, at most %g", kind, hi)
	}
	return 0, "", fmt.Errorf("must be %s", kind)
}
