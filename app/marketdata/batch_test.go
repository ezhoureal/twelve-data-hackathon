package marketdata

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"
)

// batchBody answers like Twelve Data: one symbol gets the plain body, several an object by symbol.
// Symbols starting with NO are unknown.
func batchBody(r *http.Request) string {
	one := func(sym string) string {
		if strings.HasPrefix(sym, "NO") {
			return `{"code":404,"message":"symbol not found: ` + sym + `","status":"error"}`
		}
		return dailyBody(sym, "America/New_York", "Common Stock", "2026-12-10", "2026-12-11")
	}
	syms := strings.Split(r.URL.Query().Get("symbol"), ",")
	if len(syms) == 1 {
		return one(syms[0])
	}
	parts := make([]string, len(syms))
	for i, s := range syms {
		parts[i] = fmt.Sprintf("%q:%s", s, one(s))
	}
	return "{" + strings.Join(parts, ",") + "}"
}

var saturday = time.Date(2026, 12, 12, 15, 0, 0, 0, time.UTC)

func TestBatchSharesCredits(t *testing.T) {
	td, srv := newFakeTD(t)
	td.handle("/time_series", func(w http.ResponseWriter, r *http.Request) { _, _ = io.WriteString(w, batchBody(r)) })
	st := &memStore{}
	s := newTestService(t, srv, newFakeClock(saturday), st)
	const n = 250
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() {
			sym := fmt.Sprintf("S%d", i)
			if i%50 == 0 {
				sym = fmt.Sprintf("NO%d", i)
			}
			cs, err := s.TimeSeries(context.Background(), Background, sym, Day1, DailyDepth)
			if strings.HasPrefix(sym, "NO") {
				if !errors.Is(err, ErrNoData) || !strings.Contains(err.Error(), "not found: "+sym) {
					t.Errorf("%s: %v, want its own error", sym, err)
				}
			} else if err != nil || len(cs) != 2 {
				t.Errorf("%s: %d candles, %v", sym, len(cs), err)
			}
		})
	}
	wg.Wait()
	// 250 symbols need 3 requests; allow a straggler batch on a slow machine.
	if hits := td.hit("/time_series"); hits < 3 || hits > 5 {
		t.Fatalf("%d requests for %d symbols, want 3", hits, n)
	}
	if len(st.entries) != n-5 {
		t.Fatalf("persisted %d series, want %d", len(st.entries), n-5)
	}
	s2 := newTestService(t, srv, newFakeClock(saturday), nil)
	if err := s2.LoadCache(st.entries[0]); err != nil {
		t.Fatalf("a batched body must restore like a single one: %v", err)
	}
}

func TestBatchWaitsForCreditWithItsLane(t *testing.T) {
	td, srv := newFakeTD(t)
	td.handle("/time_series", func(w http.ResponseWriter, r *http.Request) { _, _ = io.WriteString(w, batchBody(r)) })
	s := newTestService(t, srv, newFakeClock(saturday), nil)
	s.sched.observe(500, 100, true, true) // over the Background ceiling (480), under Interactive's
	get := func(ctx context.Context, p Priority, sym string) chan error {
		done := make(chan error, 1)
		go func() { _, err := s.TimeSeries(ctx, p, sym, Day1, DailyDepth); done <- err }()
		return done
	}
	members := func(n int) func() bool {
		return func() bool {
			s.batches.mu.Lock()
			defer s.batches.mu.Unlock()
			for _, g := range s.batches.open {
				return len(g.members) == n
			}
			return n == 0
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	a := get(ctx, Background, "A")
	eventually(t, "queued", func() bool { return s.sched.depth()[Background] == 1 })
	b := get(context.Background(), Background, "B")
	eventually(t, "B joined the queued batch", members(2))
	cancel()
	if err := <-a; !errors.Is(err, context.Canceled) {
		t.Fatalf("A: %v", err)
	}
	eventually(t, "A left", members(1))
	// An interactive caller of B raises the whole batch.
	if err := <-get(context.Background(), Interactive, "B"); err != nil {
		t.Fatal(err)
	}
	if err := <-b; err != nil {
		t.Fatal(err)
	}
	if q := td.lastQuery(); td.hit("/time_series") != 1 || !strings.Contains(q, "symbol=B") || strings.Contains(q, "A") {
		t.Fatalf("hits %d, last %s", td.hit("/time_series"), q)
	}

	// When every member leaves, nothing is sent.
	ctx, cancel = context.WithCancel(context.Background())
	c := get(ctx, Background, "C")
	eventually(t, "C queued", func() bool { return s.sched.depth()[Background] == 1 })
	cancel()
	<-c
	eventually(t, "ticket dropped", func() bool { return s.sched.depth()[Background] == 0 && members(0)() })
	if td.hit("/time_series") != 1 {
		t.Fatal("an abandoned batch spent a credit")
	}
}
