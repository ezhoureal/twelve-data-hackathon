package marketdata

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const testKey = "test-key-123"

// fakeTD is an httptest Twelve Data server. Handlers are keyed by path.
type fakeTD struct {
	t        *testing.T
	mu       sync.Mutex
	handlers map[string]http.HandlerFunc
	hits     map[string]int
	queries  []string
}

func newFakeTD(t *testing.T) (*fakeTD, *httptest.Server) {
	f := &fakeTD{t: t, handlers: map[string]http.HandlerFunc{}, hits: map[string]int{}}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("Authorization"); got != "apikey "+testKey {
			t.Errorf("Authorization = %q", got)
		}
		if strings.Contains(r.URL.RawQuery, testKey) {
			t.Errorf("API key leaked into the query: %s", r.URL.RawQuery)
		}
		f.mu.Lock()
		f.hits[r.URL.Path]++
		f.queries = append(f.queries, r.URL.Path+"?"+r.URL.RawQuery)
		h := f.handlers[r.URL.Path]
		f.mu.Unlock()
		if h == nil {
			http.Error(w, "no handler", http.StatusInternalServerError)
			return
		}
		h(w, r)
	}))
	t.Cleanup(srv.Close)
	return f, srv
}

func (f *fakeTD) handle(path string, h http.HandlerFunc) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.handlers[path] = h
}

func (f *fakeTD) hit(path string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.hits[path]
}

func (f *fakeTD) lastQuery() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.queries[len(f.queries)-1]
}

func jsonBody(body string) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, body)
	}
}

type memStore struct {
	mu      sync.Mutex
	entries []CacheEntry
}

func (m *memStore) SaveCache(_ context.Context, e CacheEntry) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.entries = append(m.entries, e)
	return nil
}

// testLookup mirrors condition.Lookup for the tests (objects by key, arrays by index).
func testLookup(doc any, inner string) (float64, bool) {
	cur := doc
	for seg := range strings.SplitSeq(inner, ".") {
		switch v := cur.(type) {
		case map[string]any:
			cur = v[seg]
		case []any:
			var i int
			if _, err := fmt.Sscan(seg, &i); err != nil || i < 0 || i >= len(v) {
				return 0, false
			}
			cur = v[i]
		default:
			return 0, false
		}
	}
	return num(cur)
}

func newTestService(t *testing.T, srv *httptest.Server, clk *fakeClock, store CacheStore) *Service {
	t.Helper()
	s := NewService(Config{
		APIKey:  testKey,
		BaseURL: srv.URL,
		Clock:   clk,
		Logger:  slog.New(slog.DiscardHandler),
		Cache:   store,
		Lookup:  testLookup,
	})
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go s.Run(ctx)
	return s
}

// kick re-runs the dispatcher after the fake clock moved.
func (s *Service) kickScheduler() { s.sched.kick() }

func dailyBody(symbol, tz, typ string, dates ...string) string {
	var vals []string
	for i := len(dates) - 1; i >= 0; i-- { // API default: newest first
		vals = append(vals, fmt.Sprintf(`{"datetime":%q,"open":"1.0","high":"2.0","low":"0.5","close":"%d.5","volume":"100"}`, dates[i], i+1))
	}
	return fmt.Sprintf(`{"meta":{"symbol":%q,"interval":"1day","exchange_timezone":%q,"type":%q},"values":[%s],"status":"ok"}`,
		symbol, tz, typ, strings.Join(vals, ","))
}

func TestTimeSeriesDailyParsedAndCached(t *testing.T) {
	td, srv := newFakeTD(t)
	td.handle("/time_series", jsonBody(dailyBody("AAPL", "America/New_York", "Common Stock", "2026-12-09", "2026-12-10", "2026-12-11")))
	clk := newFakeClock(time.Date(2026, 12, 12, 15, 0, 0, 0, time.UTC)) // Saturday
	s := newTestService(t, srv, clk, nil)

	cs, err := s.TimeSeries(context.Background(), Interactive, "AAPL", Day1, 500)
	if err != nil {
		t.Fatal(err)
	}
	if len(cs) != 3 || cs[0].Start.Format(time.DateOnly) != "2026-12-09" || cs[2].Close != 3.5 {
		t.Fatalf("bad candles: %+v", cs)
	}
	if cs[2].Start.Location().String() != "America/New_York" || cs[2].Start.Hour() != 0 {
		t.Fatalf("daily Start must be local midnight in the exchange tz, got %v", cs[2].Start)
	}
	if q := td.lastQuery(); !strings.Contains(q, "outputsize=500") || strings.Contains(q, "timezone") {
		t.Fatalf("daily query = %s", q)
	}
	two, err := s.TimeSeries(context.Background(), Background, "AAPL", Day1, 2)
	if err != nil || len(two) != 2 || two[1].Start.Format(time.DateOnly) != "2026-12-11" {
		t.Fatalf("sliced = %+v, %v", two, err)
	}
	if n := td.hit("/time_series"); n != 1 {
		t.Fatalf("hits = %d, want 1 (cached)", n)
	}
}

func TestDailyFreshnessAndLagging(t *testing.T) {
	td, srv := newFakeTD(t)
	var body atomic.Value
	body.Store(dailyBody("BTC/USD", "UTC", "Digital Currency", "2026-12-11"))
	td.handle("/time_series", func(w http.ResponseWriter, r *http.Request) { jsonBody(body.Load().(string))(w, r) })
	clk := newFakeClock(time.Date(2026, 12, 12, 23, 0, 0, 0, time.UTC))
	s := newTestService(t, srv, clk, nil)
	ctx := context.Background()

	if _, err := s.TimeSeries(ctx, Interactive, "BTC/USD", Day1, 500); err != nil {
		t.Fatal(err)
	}
	// Past 00:00 UTC: stale. The new bar (Dec 12) is not out yet: lagging.
	clk.Set(time.Date(2026, 12, 13, 0, 1, 0, 0, time.UTC))
	res := s.RefreshDaily(ctx, []string{"BTC/USD"}, nil)
	if len(res.Lagging) != 1 || td.hit("/time_series") != 2 {
		t.Fatalf("want lagging after one refetch: %+v hits=%d", res, td.hit("/time_series"))
	}
	clk.Advance(10 * time.Minute) // within the 15-minute retry window: cached
	_, _ = s.TimeSeries(ctx, Interactive, "BTC/USD", Day1, 500)
	if td.hit("/time_series") != 2 {
		t.Fatalf("refetched inside the lag window")
	}
	body.Store(dailyBody("BTC/USD", "UTC", "Digital Currency", "2026-12-11", "2026-12-12", "2026-12-13"))
	clk.Advance(6 * time.Minute)
	res = s.RefreshDaily(ctx, []string{"BTC/USD"}, nil)
	if len(res.Fresh) != 1 || td.hit("/time_series") != 3 {
		t.Fatalf("want fresh after the bar appeared: %+v", res)
	}
	_, _ = s.TimeSeries(ctx, Interactive, "BTC/USD", Day1, 500)
	if td.hit("/time_series") != 3 {
		t.Fatalf("fresh series refetched")
	}
}

func TestTimeSeriesIntradayUTC(t *testing.T) {
	td, srv := newFakeTD(t)
	td.handle("/time_series", jsonBody(`{"meta":{"symbol":"EUR/USD","interval":"1min","exchange_timezone":"UTC","type":"Physical Currency"},
		"values":[{"datetime":"2026-12-12 15:01:00","open":"1.1","high":"1.2","low":"1.0","close":"1.15"},
		          {"datetime":"2026-12-12 15:00:00","open":"1.0","high":"1.1","low":"0.9","close":"1.05"}],"status":"ok"}`))
	s := newTestService(t, srv, newFakeClock(time.Date(2026, 12, 12, 15, 1, 30, 0, time.UTC)), nil)
	cs, err := s.TimeSeries(context.Background(), Warmup, "EUR/USD", Min1, 500)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(td.lastQuery(), "timezone=UTC") {
		t.Fatalf("intraday must request timezone=UTC: %s", td.lastQuery())
	}
	want := time.Date(2026, 12, 12, 15, 0, 0, 0, time.UTC)
	if len(cs) != 2 || !cs[0].Start.Equal(want) || cs[1].Close != 1.15 || cs[0].Volume != 0 {
		t.Fatalf("bad intraday candles (oldest first, in-progress kept): %+v", cs)
	}
}

func TestSingleflight(t *testing.T) {
	td, srv := newFakeTD(t)
	release := make(chan struct{})
	td.handle("/time_series", func(w http.ResponseWriter, r *http.Request) {
		<-release
		jsonBody(dailyBody("MSFT", "America/New_York", "Common Stock", "2026-12-11"))(w, r)
	})
	s := newTestService(t, srv, newFakeClock(time.Date(2026, 12, 12, 15, 0, 0, 0, time.UTC)), nil)
	var wg sync.WaitGroup
	errs := make(chan error, 20)
	for range 20 {
		wg.Go(func() {
			_, err := s.TimeSeries(context.Background(), Interactive, "MSFT", Day1, 500)
			errs <- err
		})
	}
	eventually(t, "first request", func() bool { return td.hit("/time_series") == 1 })
	time.Sleep(20 * time.Millisecond)
	close(release)
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if n := td.hit("/time_series"); n != 1 {
		t.Fatalf("hits = %d, want 1", n)
	}
}

func TestEndpointNoDataCachedFailureNot(t *testing.T) {
	td, srv := newFakeTD(t)
	td.handle("/earnings", jsonBody(`{"code":404,"message":"no earnings for SPY","status":"error"}`))
	var fail atomic.Bool
	fail.Store(true)
	td.handle("/statistics", func(w http.ResponseWriter, r *http.Request) {
		if fail.Load() {
			http.Error(w, `{"code":500,"message":"boom","status":"error"}`, http.StatusInternalServerError)
			return
		}
		jsonBody(`{"meta":{"symbol":"SPY"},"statistics":{"valuations_metrics":{"trailing_pe":"21.5"}}}`)(w, r)
	})
	clk := newFakeClock(time.Date(2026, 12, 12, 15, 0, 0, 0, time.UTC))
	st := &memStore{}
	s := newTestService(t, srv, clk, st)
	ctx := context.Background()

	_, err := s.Endpoint(ctx, Interactive, "earnings", "SPY")
	if !errors.Is(err, ErrNoData) || !strings.Contains(err.Error(), "no earnings for SPY") {
		t.Fatalf("err = %v, want ErrNoData with the API reason", err)
	}
	_, err = s.Endpoint(ctx, Interactive, "earnings", "SPY")
	if !errors.Is(err, ErrNoData) || td.hit("/earnings") != 1 {
		t.Fatalf("no-data must be cached: err=%v hits=%d", err, td.hit("/earnings"))
	}
	if _, ok, ready := s.Field("SPY", "earnings.earnings.0.surprise_prc"); ok || !ready {
		t.Fatalf("no-data field: ok=%v ready=%v, want false/true", ok, ready)
	}

	// 500: two retries (1 s, 3 s on the fake clock), then an error; nothing cached.
	done := make(chan error, 1)
	go func() { _, err := s.Endpoint(ctx, Interactive, "statistics", "SPY"); done <- err }()
	for i := 1; i <= 2; i++ {
		eventually(t, "retry timer", func() bool { return td.hit("/statistics") == i && clk.pending() > 0 })
		clk.Advance(3 * time.Second)
		s.kickScheduler()
	}
	if err := <-done; !errors.Is(err, ErrUnavailable) || td.hit("/statistics") != 3 {
		t.Fatalf("err = %v hits = %d, want ErrUnavailable after 3 attempts", err, td.hit("/statistics"))
	}
	if _, _, ready := s.Field("SPY", "statistics.valuations_metrics.trailing_pe"); ready {
		t.Fatal("failed fetch must be Unknown")
	}
	fail.Store(false)
	eventually(t, "field prefetch after cooldown", func() bool {
		clk.Advance(time.Minute)
		v, ok, ready := s.Field("SPY", "statistics.valuations_metrics.trailing_pe")
		return ready && ok && v == 21.5
	})
	if _, ok, ready := s.Field("SPY", "statistics.nope"); ok || !ready {
		t.Fatal("absent path must be False (ok=false, ready=true)")
	}

	// Restart: a new service loaded from the persisted entries makes no calls.
	td2, srv2 := newFakeTD(t)
	s2 := newTestService(t, srv2, clk, nil)
	st.mu.Lock()
	for _, e := range st.entries {
		if err := s2.LoadCache(e); err != nil {
			t.Fatal(err)
		}
	}
	st.mu.Unlock()
	if _, err := s2.Endpoint(ctx, Interactive, "earnings", "SPY"); !errors.Is(err, ErrNoData) {
		t.Fatalf("restored no-data: %v", err)
	}
	if v, ok, _ := s2.Field("SPY", "statistics.valuations_metrics.trailing_pe"); !ok || v != 21.5 {
		t.Fatal("restored statistics missing")
	}
	if td2.hit("/earnings")+td2.hit("/statistics") != 0 {
		t.Fatal("restored cache spent credits")
	}
}

func TestFundamentalsTTL(t *testing.T) {
	for _, sym := range []string{"AAPL", "MSFT", "SPY", "X", "BTC/USD"} {
		if d := fundamentalsTTL(sym); d < 18*time.Hour || d >= 24*time.Hour {
			t.Errorf("ttl(%s) = %v, want [18h, 24h)", sym, d)
		}
	}
	if fundamentalsTTL("AAPL") == fundamentalsTTL("MSFT") {
		t.Error("TTL should be staggered by symbol")
	}
}

func Test429WaitsForNextMinute(t *testing.T) {
	td, srv := newFakeTD(t)
	var calls atomic.Int32
	td.handle("/time_series", func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = io.WriteString(w, `{"code":429,"message":"limit","status":"error"}`)
			return
		}
		jsonBody(dailyBody("AAPL", "America/New_York", "Common Stock", "2026-12-11"))(w, r)
	})
	clk := newFakeClock(time.Date(2026, 12, 12, 12, 0, 30, 0, time.UTC))
	s := newTestService(t, srv, clk, nil)
	done := make(chan error, 1)
	go func() { _, err := s.TimeSeries(context.Background(), Interactive, "AAPL", Day1, 500); done <- err }()
	eventually(t, "requeued after 429", func() bool { return s.sched.depth()[Interactive] == 1 })
	time.Sleep(20 * time.Millisecond)
	if td.hit("/time_series") != 1 {
		t.Fatal("retried right away after 429")
	}
	clk.Set(time.Date(2026, 12, 12, 12, 1, 0, 300e6, time.UTC))
	s.kickScheduler()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if td.hit("/time_series") != 2 {
		t.Fatalf("hits = %d, want 2", td.hit("/time_series"))
	}
}

func TestCreditHeadersAndCancelSpendsNothing(t *testing.T) {
	td, srv := newFakeTD(t)
	td.handle("/time_series", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("api-credits-used", "600")
		w.Header().Set("api-credits-left", "10")
		jsonBody(dailyBody(r.URL.Query().Get("symbol"), "America/New_York", "Common Stock", "2026-12-11"))(w, r)
	})
	clk := newFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
	s := newTestService(t, srv, clk, nil)
	if _, err := s.TimeSeries(context.Background(), Interactive, "AAPL", Day1, 500); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { _, err := s.TimeSeries(ctx, Interactive, "MSFT", Day1, 500); done <- err }()
	eventually(t, "queued behind the header count", func() bool { return s.sched.depth()[Interactive] == 1 })
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v", err)
	}
	eventually(t, "dequeued", func() bool { return s.sched.depth()[Interactive] == 0 })
	clk.Advance(time.Minute)
	s.kickScheduler()
	time.Sleep(20 * time.Millisecond)
	if n := td.hit("/time_series"); n != 1 {
		t.Fatalf("hits = %d, want 1: a canceled queued call must cost nothing", n)
	}
}

func TestLaneUpgrade(t *testing.T) {
	td, srv := newFakeTD(t)
	td.handle("/statistics", jsonBody(`{"statistics":{}}`))
	clk := newFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
	s := newTestService(t, srv, clk, nil)
	s.sched.observe(500, 100, true, true) // above the Background ceiling (480), below 600
	ctx := context.Background()
	bg := make(chan error, 1)
	go func() { _, err := s.Endpoint(ctx, Background, "statistics", "AAPL"); bg <- err }()
	eventually(t, "background queued", func() bool { return s.sched.depth()[Background] == 1 })
	if _, err := s.Endpoint(ctx, Interactive, "statistics", "AAPL"); err != nil {
		t.Fatal(err)
	}
	if err := <-bg; err != nil {
		t.Fatal(err)
	}
	if td.hit("/statistics") != 1 {
		t.Fatal("want one shared call")
	}
}

func TestIndicatorDaily(t *testing.T) {
	td, srv := newFakeTD(t)
	td.handle("/willr", jsonBody(`{"meta":{"symbol":"AAPL","interval":"1day","exchange_timezone":"America/New_York","type":"Common Stock",
		"indicator":{"name":"WILLR","time_period":14}},
		"values":[{"datetime":"2026-12-11","willr":"-20.5","close":"10"},{"datetime":"2026-12-10","willr":"-80"}],"status":"ok"}`))
	td.handle("/nosuch", jsonBody(`{"code":400,"message":"indicator nosuch not found","status":"error"}`))
	st := &memStore{}
	s := newTestService(t, srv, newFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)), st)
	ctx := context.Background()
	pts, err := s.Indicator(ctx, Interactive, "AAPL", "willr", Day1, map[string]string{"time_period": "14"}, 500)
	if err != nil {
		t.Fatal(err)
	}
	if q := td.lastQuery(); !strings.Contains(q, "time_period=14") || strings.Contains(q, "time_period=14.") {
		t.Fatalf("params must be integers without decimals: %s", td.lastQuery())
	}
	if len(pts) != 2 || pts[1].Values["willr"] != -20.5 || len(pts[1].Values) != 1 || pts[0].Start.Format(time.DateOnly) != "2026-12-10" {
		t.Fatalf("bad points: %+v", pts)
	}
	if _, err := s.Indicator(ctx, Interactive, "AAPL", "willr", Day1, map[string]string{"time_period": "14"}, 500); err != nil || td.hit("/willr") != 1 {
		t.Fatalf("daily indicator must be cached: %v", err)
	}
	if len(st.entries) != 1 || st.entries[0].Endpoint != "ind:willr" {
		t.Fatalf("persisted = %+v", st.entries)
	}
	if _, err := s.Indicator(ctx, Interactive, "AAPL", "nosuch", Day1, nil, 500); !errors.Is(err, ErrNoData) || !strings.Contains(err.Error(), "not found") {
		t.Fatalf("400 must be ErrNoData with the reason: %v", err)
	}
}

func TestRefreshDailyBuckets(t *testing.T) {
	td, srv := newFakeTD(t)
	td.handle("/time_series", func(w http.ResponseWriter, r *http.Request) {
		switch sym := r.URL.Query().Get("symbol"); sym {
		case "AAPL":
			jsonBody(dailyBody(sym, "America/New_York", "Common Stock", "2026-12-10", "2026-12-11"))(w, r)
		case "ETH/USD":
			jsonBody(dailyBody(sym, "UTC", "Digital Currency", "2026-12-10"))(w, r)
		default:
			jsonBody(`{"code":400,"message":"symbol not found","status":"error"}`)(w, r)
		}
	})
	td.handle("/statistics", jsonBody(`{"statistics":{}}`))
	s := newTestService(t, srv, newFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)), nil)
	res := s.RefreshDaily(context.Background(), []string{"AAPL", "ETH/USD", "NOPE"}, []string{"statistics"})
	if len(res.Fresh) != 1 || res.Fresh[0] != "AAPL" || len(res.Lagging) != 1 || res.Lagging[0] != "ETH/USD" {
		t.Fatalf("buckets: %+v", res)
	}
	if !errors.Is(res.Failed["NOPE"], ErrNoData) {
		t.Fatalf("NOPE: %v", res.Failed["NOPE"])
	}
	if td.hit("/statistics") != 3 {
		t.Fatalf("statistics hits = %d", td.hit("/statistics"))
	}
}

func TestKeyNeverInErrors(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hj, _ := w.(http.Hijacker)
		c, _, _ := hj.Hijack()
		_ = c.Close()
	}))
	defer srv.Close()
	clk := newFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
	s := newTestService(t, srv, clk, nil)
	done := make(chan error, 1)
	go func() { _, err := s.Endpoint(context.Background(), Interactive, "statistics", "AAPL"); done <- err }()
	var err error
	eventually(t, "network error", func() bool {
		select {
		case err = <-done:
			return true
		default:
			clk.Advance(time.Second)
			s.kickScheduler()
			return false
		}
	})
	if err == nil || strings.Contains(err.Error(), testKey) {
		t.Fatalf("err = %v", err)
	}
}

func TestFieldPaths(t *testing.T) {
	_, srv := newFakeTD(t)
	s := newTestService(t, srv, newFakeClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)), nil)
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	if _, err := s.putDoc("earnings", "AAPL", []byte(`{"meta":{},"earnings":[{"surprise_prc":"1.5"},{"surprise_prc":-2}],"status":"ok"}`), now); err != nil {
		t.Fatal(err)
	}
	if _, err := s.putDoc("statistics", "AAPL", []byte(`{"meta":{},"statistics":{"valuations_metrics":{"trailing_pe":30.16}}}`), now); err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		path      string
		v         float64
		ok, ready bool
	}{
		{"earnings.earnings.0.surprise_prc", 1.5, true, true},
		{"earnings.earnings.1.surprise_prc", -2, true, true},
		{"earnings.earnings.2.surprise_prc", 0, false, true},
		{"statistics.valuations_metrics.trailing_pe", 30.16, true, true},            // spec spelling
		{"statistics.statistics.valuations_metrics.trailing_pe", 30.16, true, true}, // literal spelling
		{"statistics.nope", 0, false, true},
	}
	for _, c := range cases {
		v, ok, ready := s.Field("AAPL", c.path)
		if v != c.v || ok != c.ok || ready != c.ready {
			t.Errorf("Field(%s) = %v,%v,%v want %v,%v,%v", c.path, v, ok, ready, c.v, c.ok, c.ready)
		}
	}
}
