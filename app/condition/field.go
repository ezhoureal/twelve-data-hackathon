package condition

import (
	"sort"
	"strings"
)

// FieldEndpoints are the Twelve Data per-symbol endpoints a field path may start with.
// Adding a data source for fields is one line here (marketdata.Client.Endpoint serves any).
var FieldEndpoints = map[string]bool{
	"statistics": true, "earnings": true, "income_statement": true, "balance_sheet": true,
	"cash_flow": true, "profile": true, "dividends": true, "splits": true, "quote": true,
	"price_target": true, "recommendations": true, "earnings_estimate": true,
	"revenue_estimate": true, "eps_trend": true, "eps_revisions": true, "growth_estimates": true,
	"analyst_ratings/light": true, "analyst_ratings/us_equities": true, "key_executives": true,
	"institutional_holders": true, "fund_holders": true, "insider_transactions": true,
	"market_cap": true, "tax_info": true, "direct_holders": true, "eod": true,
	"income_statement/consolidated": true, "balance_sheet/consolidated": true,
	"cash_flow/consolidated": true, "edgar_filings/archive": true, "dividends_calendar": true,
}

type fieldOperand string

func parseField(arg any, path string, d *depsBuilder) (Operand, error) {
	s, ok := arg.(string)
	ep, inner := SplitField(s)
	if !ok || ep == "" || inner == "" || strings.Contains(s, "..") || strings.HasSuffix(s, ".") {
		return nil, invalid(path, `expected "endpoint.path", e.g. "statistics.valuations_metrics.trailing_pe" or "earnings.earnings.0.surprise_prc"`)
	}
	if !FieldEndpoints[ep] {
		return nil, invalid(path, "unknown endpoint %q; supported: %s", ep, list(endpointNames()))
	}
	d.fields[s] = true
	return fieldOperand(s), nil
}

func (o fieldOperand) Value(_ *Snapshot, f FieldSource, symbol string) Val {
	if f == nil {
		return Val{St: StatusUnknown}
	}
	v, ok, ready := f.Field(symbol, string(o))
	switch {
	case !ready:
		return Val{St: StatusUnknown}
	case !ok:
		return Val{St: Missing}
	}
	return Val{X: v}
}

func (o fieldOperand) Label() string { return string(o) }

// SplitField splits "earnings.earnings.0.eps" into the endpoint "earnings" and the path
// inside its response "earnings.0.eps".
func SplitField(path string) (endpoint, inner string) {
	ep, in, _ := strings.Cut(path, ".")
	return ep, in
}

func endpointNames() []string {
	out := make([]string, 0, len(FieldEndpoints))
	for k := range FieldEndpoints {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
