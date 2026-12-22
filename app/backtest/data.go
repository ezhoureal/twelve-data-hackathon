package backtest

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"hackathon-backend/app/condition"
	"hackathon-backend/app/indicator"
	"hackathon-backend/app/marketdata"
)

// Need is the daily data one symbol needs: the union of its rules' Deps.
type Need struct {
	Indicators []indicator.Spec
	Endpoints  []string
}

// Add merges a rule's dependencies into n.
func (n *Need) Add(d condition.Deps) {
	have := map[string]bool{}
	for _, s := range n.Indicators {
		have[s.Key()] = true
	}
	for _, s := range d.Indicators {
		if !have[s.Key()] {
			have[s.Key()] = true
			n.Indicators = append(n.Indicators, s)
		}
	}
	for _, e := range d.Endpoints {
		if !contains(n.Endpoints, e) {
			n.Endpoints = append(n.Endpoints, e)
		}
	}
}

// SymbolData is the loaded daily data of one symbol.
type SymbolData struct {
	Symbol string
	Bars   []Bar                 // closed candles, oldest first, with indicator values
	Fields condition.FieldSource // the symbol's endpoint documents
	// Err is set when the candles could not be loaded (Bars is then empty).
	Err error
	// Partial lists failures that leave some values Unknown: API indicators and endpoints
	// that could not be fetched (*DataError), or an API indicator whose output is
	// ambiguous (*condition.ValidationError). The scheduler tolerates them; the backtest
	// reports them.
	Partial []error
}

// DataError is a failed fetch. Rejected means the API answered that the request is
// invalid or has no data (bad indicator name/params, unknown symbol) rather than failing.
type DataError struct {
	Symbol, What string
	Rejected     bool
	Err          error
}

func (e *DataError) Error() string { return fmt.Sprintf("%s for %s: %v", e.What, e.Symbol, e.Err) }
func (e *DataError) Unwrap() error { return e.Err }

// rejected reports whether err is the API refusing the request rather than a transient
// failure: marketdata.ErrNoData, or any error carrying a 4xx status other than 429.
func rejected(err error) bool {
	if errors.Is(err, marketdata.ErrNoData) {
		return true
	}
	var sc interface{ StatusCode() int }
	if errors.As(err, &sc) {
		c := sc.StatusCode()
		return c >= 400 && c < 500 && c != 429
	}
	return false
}

// Load fetches and evaluates one symbol's daily data: Depth daily candles (only closed
// ones are kept), local indicators, API indicators (L11) and endpoint documents.
// Every fetch goes through the credit-scheduled client on lane p. docSlots, if not nil, bounds the
// endpoint calls in flight across symbols.
func Load(ctx context.Context, c marketdata.Client, p marketdata.Priority, symbol string, need Need, now time.Time, docSlots chan struct{}) *SymbolData {
	sd := &SymbolData{Symbol: symbol}
	cs, err := c.TimeSeries(ctx, p, symbol, marketdata.Day1, indicator.Depth)
	if err != nil {
		sd.Err = &DataError{Symbol: symbol, What: "daily candles", Rejected: rejected(err), Err: err}
		sd.Fields = docFields{}
		return sd
	}
	sd.Bars = Snapshots(ClosedBars(cs, MarketOf(symbol), now), need.Indicators)
	for _, s := range need.Indicators {
		if s.Local() {
			continue
		}
		pts, err := c.Indicator(ctx, p, symbol, s.Name, s.Interval, s.Query(), indicator.Depth)
		if err != nil {
			sd.Partial = append(sd.Partial, &DataError{Symbol: symbol, What: "indicator " + s.Key(), Rejected: rejected(err), Err: err})
			continue
		}
		if err := ApplyRemote(sd.Bars, s, pts); err != nil {
			sd.Partial = append(sd.Partial, err)
		}
	}
	docs := docFields{}
	for _, ep := range need.Endpoints {
		if docSlots != nil {
			docSlots <- struct{}{}
		}
		raw, err := c.Endpoint(ctx, p, ep, symbol)
		if docSlots != nil {
			<-docSlots
		}
		switch {
		case errors.Is(err, marketdata.ErrNoData):
			docs[ep] = doc{ready: true} // no document: every path is missing (False)
		case err != nil:
			docs[ep] = doc{}
			sd.Partial = append(sd.Partial, &DataError{Symbol: symbol, What: "endpoint " + ep, Err: err})
		default:
			v, derr := condition.DecodeDoc(raw)
			if derr != nil {
				docs[ep] = doc{}
				sd.Partial = append(sd.Partial, &DataError{Symbol: symbol, What: "endpoint " + ep, Err: derr})
				continue
			}
			docs[ep] = doc{ready: true, v: v}
		}
	}
	sd.Fields = docs
	return sd
}

// LoadAll runs Load for every symbol at once, so that the client can fetch their candles and
// indicators in shared requests. Endpoints take one symbol per call: at most parallel are in flight.
func LoadAll(ctx context.Context, c marketdata.Client, p marketdata.Priority, needs map[string]Need, now time.Time, parallel int) map[string]*SymbolData {
	out := make(map[string]*SymbolData, len(needs))
	var mu sync.Mutex
	var wg sync.WaitGroup
	slots := make(chan struct{}, max(1, parallel))
	for sym, need := range needs {
		wg.Go(func() {
			sd := Load(ctx, c, p, sym, need, now, slots)
			mu.Lock()
			out[sym] = sd
			mu.Unlock()
		})
	}
	wg.Wait()
	return out
}

type doc struct {
	ready bool
	v     any // nil: no document
}

// docFields serves one symbol's field paths from its endpoint documents. Fields are the
// current value, so the backtest uses the same value on every day (spec).
type docFields map[string]doc

func (d docFields) Field(_, path string) (float64, bool, bool) {
	ep, inner := condition.SplitField(path)
	e, ok := d[ep]
	if !ok || !e.ready {
		return 0, false, false
	}
	if e.v == nil {
		return 0, false, true
	}
	v, ok := condition.Lookup(e.v, inner)
	if !ok {
		// Some endpoints wrap their body in a key named like the endpoint (/statistics is
		// {"statistics": {...}}), while rules write "statistics.valuations_metrics...".
		if m, isObj := e.v.(map[string]any); isObj {
			if inside, has := m[ep]; has {
				v, ok = condition.Lookup(inside, inner)
			}
		}
	}
	return v, ok, true
}
