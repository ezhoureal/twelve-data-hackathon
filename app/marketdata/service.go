package marketdata

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

// DailyDepth is how many daily bars are fetched and cached per symbol (D6, D12): 1 credit.
const DailyDepth = 500

// UncachedEndpoints are per-symbol endpoints served fresh on every call (singleflight only).
// Every other endpoint is treated as fundamentals: cached ≤ 24 h per (endpoint, symbol).
var UncachedEndpoints = map[string]bool{"news": true, "press_releases": true, "price": true, "api_usage": true}

// Config configures the REST side of the package.
type Config struct {
	APIKey           string        // TWELVEDATA_API_KEY; never logged
	BaseURL          string        // default https://api.twelvedata.com
	CreditsPerMinute int           // default 600 (plan: 610; 10 kept for skew)
	HTTPTimeout      time.Duration // per attempt, default 20s
	HTTPClient       *http.Client  // default &http.Client{}
	Clock            Clock         // default wall clock
	Logger           *slog.Logger  // default slog.Default()
	Cache            CacheStore    // persistence of cached bodies; nil = none
	// Lookup walks the path inside one endpoint's response (condition.Lookup). Required by Field.
	Lookup func(doc any, inner string) (float64, bool)
}

// Service is the credit-scheduled Twelve Data REST client (Client), the daily and fundamentals
// caches, and the FieldSource for field operands.
type Service struct {
	key     string
	base    string
	timeout time.Duration
	http    *http.Client
	clock   Clock
	log     *slog.Logger
	store   CacheStore
	lookup  func(doc any, inner string) (float64, bool)

	sched   *scheduler
	flights *flights
	batches *batcher

	mu          sync.RWMutex
	daily       map[string]*dailyEntry // symbol
	docs        map[string]*docEntry   // endpoint|symbol
	inds        map[string]*indEntry   // indicator key
	prefetching map[string]bool        // endpoint|symbol with a Field-triggered fetch running
	cooldown    map[string]time.Time   // endpoint|symbol → no Field-triggered fetch before
}

var _ Client = (*Service)(nil)

// NewService builds the client. Call Run to start the credit dispatcher.
func NewService(cfg Config) *Service {
	s := &Service{
		key:         cfg.APIKey,
		base:        strings.TrimRight(cfg.BaseURL, "/"),
		timeout:     cfg.HTTPTimeout,
		http:        cfg.HTTPClient,
		clock:       cfg.Clock,
		log:         cfg.Logger,
		store:       cfg.Cache,
		lookup:      cfg.Lookup,
		daily:       map[string]*dailyEntry{},
		docs:        map[string]*docEntry{},
		inds:        map[string]*indEntry{},
		prefetching: map[string]bool{},
		cooldown:    map[string]time.Time{},
	}
	if s.base == "" {
		s.base = "https://api.twelvedata.com"
	}
	if s.timeout <= 0 {
		s.timeout = 20 * time.Second
	}
	if s.http == nil {
		s.http = &http.Client{}
	}
	if s.clock == nil {
		s.clock = realClock{}
	}
	if s.log == nil {
		s.log = slog.Default()
	}
	limit := cfg.CreditsPerMinute
	if limit <= 0 {
		limit = 600
	}
	s.sched = newScheduler(s.clock, limit)
	s.flights = newFlights(s.sched)
	s.batches = newBatcher(s)
	return s
}

// Run dispatches credits until ctx ends. REST calls block until it runs.
func (s *Service) Run(ctx context.Context) { s.sched.run(ctx) }

// TimeSeries implements Client. Daily requests up to DailyDepth bars are served from the daily
// cache (one fetch per symbol per trading day); intraday requests always go to the API with
// timezone=UTC (warm-up, gap backfill).
func (s *Service) TimeSeries(ctx context.Context, p Priority, symbol string, iv Interval, outputsize int) ([]Candle, error) {
	if outputsize < 1 || outputsize > 5000 {
		return nil, fmt.Errorf("outputsize %d: must be 1..5000", outputsize)
	}
	if iv == Day1 && outputsize <= DailyDepth {
		cs, err := s.dailySeries(ctx, p, symbol)
		if err != nil {
			return nil, err
		}
		if len(cs) > outputsize {
			cs = cs[len(cs)-outputsize:]
		}
		return append([]Candle(nil), cs...), nil
	}
	key := "ts|" + symbol + "|" + string(iv) + "|" + strconv.Itoa(outputsize)
	v, err := s.flights.do(ctx, p, key, func(f *flight) (any, error) {
		body, err := s.batches.call(f, "/time_series", seriesQuery(symbol, iv, outputsize))
		if err != nil {
			return nil, err
		}
		b, err := decodeSeries(body)
		if err != nil {
			return nil, err
		}
		return b.candles(iv)
	})
	if err != nil {
		return nil, err
	}
	return append([]Candle(nil), v.([]Candle)...), nil
}

func seriesQuery(symbol string, iv Interval, outputsize int) url.Values {
	q := url.Values{}
	q.Set("symbol", symbol)
	q.Set("interval", string(iv))
	q.Set("outputsize", strconv.Itoa(outputsize))
	q.Set("order", "asc")
	if iv != Day1 {
		q.Set("timezone", "UTC")
	}
	return q
}

// dailySeries returns the cached 500-bar daily series, fetching it when stale. The returned
// slice is shared: callers copy before handing it out.
func (s *Service) dailySeries(ctx context.Context, p Priority, symbol string) ([]Candle, error) {
	now := s.clock.Now()
	s.mu.RLock()
	e := s.daily[symbol]
	s.mu.RUnlock()
	if e != nil && e.fresh(now) {
		return e.candles, nil
	}
	v, err := s.flights.do(ctx, p, "ts|"+symbol+"|1day|"+strconv.Itoa(DailyDepth), func(f *flight) (any, error) {
		body, err := s.batches.call(f, "/time_series", seriesQuery(symbol, Day1, DailyDepth))
		if err != nil {
			return nil, err
		}
		fetched := s.clock.Now()
		e, err := s.putDaily(symbol, body, fetched)
		if err != nil {
			return nil, err
		}
		s.persist(CacheEntry{Endpoint: "time_series", Symbol: symbol, Params: dailyParams, FetchedAt: fetched, Body: body})
		return e.candles, nil
	})
	if err != nil {
		return nil, err
	}
	return v.([]Candle), nil
}

// Endpoint implements Client. Fundamentals are cached per (endpoint, symbol) with a TTL of
// 18–24 h staggered by symbol; "no data" answers are cached too and returned as ErrNoData.
func (s *Service) Endpoint(ctx context.Context, p Priority, endpoint, symbol string) (json.RawMessage, error) {
	if UncachedEndpoints[endpoint] {
		v, err := s.flights.do(ctx, p, "ep|"+endpoint+"|"+symbol, func(f *flight) (any, error) {
			return s.call(f, "/"+endpoint, url.Values{"symbol": {symbol}})
		})
		if err != nil {
			return nil, err
		}
		return json.RawMessage(v.([]byte)), nil
	}
	now := s.clock.Now()
	key := endpoint + "|" + symbol
	s.mu.RLock()
	e := s.docs[key]
	s.mu.RUnlock()
	if e == nil || !e.fresh(now, symbol) {
		v, err := s.flights.do(ctx, p, "ep|"+key, func(f *flight) (any, error) {
			return s.fetchDoc(f, endpoint, symbol)
		})
		if err != nil {
			return nil, err
		}
		e = v.(*docEntry)
	}
	if e.noData {
		return nil, fmt.Errorf("%s for %s: %w: %s", endpoint, symbol, ErrNoData, e.reason)
	}
	return e.raw, nil
}

func (s *Service) fetchDoc(f *flight, endpoint, symbol string) (*docEntry, error) {
	body, err := s.call(f, "/"+endpoint, url.Values{"symbol": {symbol}})
	var apiErr *apiError
	if err != nil && !(errors.As(err, &apiErr) && apiErr.noData()) {
		return nil, err
	}
	if err != nil {
		body, _ = json.Marshal(map[string]any{"code": apiErr.Code, "message": apiErr.Message, "status": "error"})
	}
	fetched := s.clock.Now()
	e, perr := s.putDoc(endpoint, symbol, body, fetched)
	if perr != nil {
		return nil, perr
	}
	s.persist(CacheEntry{Endpoint: endpoint, Symbol: symbol, FetchedAt: fetched, Body: body})
	return e, nil
}

// Indicator implements Client (ruling L11). Daily results are cached per trading day and
// persisted; intraday results are cached until the current bar ends.
func (s *Service) Indicator(ctx context.Context, p Priority, symbol, name string, iv Interval, params map[string]string, outputsize int) ([]IndicatorPoint, error) {
	if outputsize < 1 || outputsize > 5000 {
		return nil, fmt.Errorf("outputsize %d: must be 1..5000", outputsize)
	}
	pq := indicatorParams(iv, params, outputsize)
	key := indKey(name, symbol, pq)
	now := s.clock.Now()
	s.mu.RLock()
	e := s.inds[key]
	s.mu.RUnlock()
	if e == nil || !e.fresh(now) {
		v, err := s.flights.do(ctx, p, key, func(f *flight) (any, error) {
			q := url.Values{}
			for k, vs := range pq {
				q[k] = vs
			}
			q.Set("symbol", symbol)
			q.Set("order", "asc")
			if iv != Day1 {
				q.Set("timezone", "UTC")
			}
			body, err := s.batches.call(f, "/"+url.PathEscape(name), q)
			if err != nil {
				return nil, err
			}
			fetched := s.clock.Now()
			e, err := s.putIndicator(name, symbol, pq, body, fetched)
			if err != nil {
				return nil, err
			}
			if iv == Day1 {
				s.persist(CacheEntry{Endpoint: "ind:" + name, Symbol: symbol, Params: pq.Encode(), FetchedAt: fetched, Body: body})
			}
			return e, nil
		})
		if err != nil {
			return nil, err
		}
		e = v.(*indEntry)
	}
	out := make([]IndicatorPoint, len(e.points))
	for i, pt := range e.points {
		vals := make(map[string]float64, len(pt.Values))
		for k, x := range pt.Values {
			vals[k] = x
		}
		out[i] = IndicatorPoint{Start: pt.Start, Values: vals}
	}
	return out, nil
}

// indicatorParams is the canonical query of an indicator call minus the symbol.
func indicatorParams(iv Interval, params map[string]string, outputsize int) url.Values {
	q := url.Values{}
	for k, v := range params {
		q.Set(k, v)
	}
	q.Set("interval", string(iv))
	q.Set("outputsize", strconv.Itoa(outputsize))
	return q
}

func indKey(name, symbol string, pq url.Values) string {
	return "ind|" + name + "|" + symbol + "|" + pq.Encode()
}

func (s *Service) persist(e CacheEntry) {
	if s.store == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := s.store.SaveCache(ctx, e); err != nil {
		s.log.Warn("persist api cache", "endpoint", e.Endpoint, "symbol", e.Symbol, "err", err)
	}
}
