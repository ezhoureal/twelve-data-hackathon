package marketdata

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
)

// fakeWS is a Twelve Data WebSocket server: it records client messages and lets the test push
// frames to, or drop, the current connection.
type fakeWS struct {
	mu    sync.Mutex
	conns []*websocket.Conn
	msgs  chan map[string]any
}

func newFakeWS(t *testing.T) (*fakeWS, string) {
	f := &fakeWS{msgs: make(chan map[string]any, 100)}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-TD-APIKEY") != testKey || strings.Contains(r.URL.RawQuery, testKey) {
			t.Errorf("bad auth: header %q query %q", r.Header.Get("X-TD-APIKEY"), r.URL.RawQuery)
		}
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		f.mu.Lock()
		f.conns = append(f.conns, c)
		f.mu.Unlock()
		for {
			_, data, err := c.Read(r.Context())
			if err != nil {
				return
			}
			var m map[string]any
			_ = json.Unmarshal(data, &m)
			if m["action"] != "heartbeat" {
				f.msgs <- m
			}
		}
	}))
	t.Cleanup(srv.Close)
	return f, "ws" + strings.TrimPrefix(srv.URL, "http")
}

func (f *fakeWS) current() *websocket.Conn {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.conns) == 0 {
		return nil
	}
	return f.conns[len(f.conns)-1]
}

func (f *fakeWS) send(t *testing.T, frame string) {
	t.Helper()
	if err := f.current().Write(context.Background(), websocket.MessageText, []byte(frame)); err != nil {
		t.Fatal(err)
	}
}

func (f *fakeWS) next(t *testing.T) (action, symbols string) {
	t.Helper()
	select {
	case m := <-f.msgs:
		p, _ := m["params"].(map[string]any)
		s, _ := p["symbols"].(string)
		a, _ := m["action"].(string)
		return a, s
	case <-time.After(2 * time.Second):
		t.Fatal("no client message")
		return "", ""
	}
}

func (f *fakeWS) quiet(t *testing.T, d time.Duration) {
	t.Helper()
	select {
	case m := <-f.msgs:
		t.Fatalf("unexpected client message %v", m)
	case <-time.After(d):
	}
}

func newTestStream(t *testing.T, url string, max int) *WSStream {
	w := NewStream(StreamConfig{
		APIKey: testKey, URL: url, MaxSymbols: max,
		Heartbeat: 50 * time.Millisecond, PingWait: time.Second, Coalesce: 10 * time.Millisecond,
		Logger: slog.New(slog.DiscardHandler),
	})
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go w.Run(ctx)
	return w
}

func TestStreamSubscribeRefcountAndTicks(t *testing.T) {
	srv, url := newFakeWS(t)
	w := newTestStream(t, url, 1500)
	_ = w.Acquire("EUR/USD")
	_ = w.Acquire("BTC/USD")
	_ = w.Acquire("EUR/USD")
	a, syms := srv.next(t)
	if a != "subscribe" {
		t.Fatalf("got %s %s", a, syms)
	}
	if syms != "BTC/USD,EUR/USD" { // the first sync may have caught only one; accept a second message
		a2, s2 := srv.next(t)
		if a2 != "subscribe" || !strings.Contains(syms+","+s2, "BTC/USD") || !strings.Contains(syms+","+s2, "EUR/USD") {
			t.Fatalf("subscribe %q then %s %q", syms, a2, s2)
		}
	}

	srv.send(t, `{"event":"price","symbol":"EUR/USD","currency_base":"Euro","type":"Physical Currency","timestamp":1765551600,"price":1.0852,"bid":1.0851,"ask":1.0853}`)
	srv.send(t, `{"event":"price","symbol":"XXX","timestamp":1765551600,"price":1}`) // not subscribed: dropped
	srv.send(t, `{"event":"price","symbol":"BTC/USD","timestamp":"1765551601.250","price":"97000.5"}`)
	got := []Tick{<-w.Ticks(), <-w.Ticks()}
	// The feed's timestamp is the price's minute (candle); At is the arrival moment.
	if got[0].Symbol != "EUR/USD" || got[0].Price != 1.0852 || !got[0].Minute.Equal(time.Unix(1765551600, 0)) || got[0].At.IsZero() {
		t.Fatalf("tick 0 = %+v", got[0])
	}
	if got[1].Symbol != "BTC/USD" || got[1].Price != 97000.5 || !got[1].Minute.Equal(time.Unix(1765551601, 250e6)) {
		t.Fatalf("tick 1 = %+v", got[1])
	}

	w.Release("EUR/USD")
	srv.quiet(t, 100*time.Millisecond) // one ref left
	w.Release("EUR/USD")
	if a, s := srv.next(t); a != "unsubscribe" || s != "EUR/USD" {
		t.Fatalf("got %s %s", a, s)
	}
}

func TestStreamCapacity(t *testing.T) {
	w := NewStream(StreamConfig{MaxSymbols: 2, Logger: slog.New(slog.DiscardHandler)})
	if w.Acquire("A") != nil || w.Acquire("B") != nil || w.Acquire("A") != nil {
		t.Fatal("unexpected error under the cap")
	}
	if err := w.Acquire("C"); !errors.Is(err, ErrCapacity) {
		t.Fatalf("err = %v, want ErrCapacity", err)
	}
	w.Release("B")
	if err := w.Acquire("C"); err != nil {
		t.Fatal(err)
	}
}

func TestStreamReconnectResubscribes(t *testing.T) {
	srv, url := newFakeWS(t)
	w := newTestStream(t, url, 1500)
	_ = w.Acquire("ETH/USD")
	if a, s := srv.next(t); a != "subscribe" || s != "ETH/USD" {
		t.Fatalf("got %s %s", a, s)
	}
	_ = srv.current().Close(websocket.StatusGoingAway, "bye")
	if a, s := srv.next(t); a != "subscribe" || s != "ETH/USD" {
		t.Fatalf("after reconnect got %s %s", a, s)
	}
	eventually(t, "reconnect counted", func() bool { return w.Stats().Reconnects == 1 && w.Stats().Connected })
}

func TestTickQueueConflation(t *testing.T) {
	q := newTickQueue(2)
	tk := func(s string, p float64) Tick { return Tick{Symbol: s, Price: p} }
	q.Push(tk("A", 1))
	q.Push(tk("A", 2))
	q.Push(tk("A", 3)) // FIFO full → conflation
	q.Push(tk("B", 1))
	if !q.Push(tk("A", 4)) { // replaces A3
		t.Fatal("expected a drop")
	}
	var got []float64
	var syms []string
	for {
		x, ok := q.pop()
		if !ok {
			break
		}
		got = append(got, x.Price)
		syms = append(syms, x.Symbol)
	}
	if strings.Join(syms, "") != "AAAB" || got[2] != 4 {
		t.Fatalf("order %v %v", syms, got)
	}
	if q.dropped() != 1 {
		t.Fatalf("dropped = %d", q.dropped())
	}
	q.Push(tk("C", 1)) // drained: back to FIFO
	if q.n != 1 {
		t.Fatal("expected FIFO mode after draining")
	}
}

func TestParseUnix(t *testing.T) {
	cases := map[string]time.Time{
		"1765551600":     time.Unix(1765551600, 0),
		"1765551600.5":   time.Unix(1765551600, 500e6),
		"1765551600123":  time.UnixMilli(1765551600123),
		"1765551600.001": time.Unix(1765551600, 1e6),
	}
	for in, want := range cases {
		got, err := parseUnix(in)
		if err != nil || !got.Equal(want) {
			t.Errorf("parseUnix(%s) = %v, %v", in, got, err)
		}
	}
}

// Frames as captured from the live feed: a refusal names symbol and exchange separately.
func TestStreamRetriesRefusedSymbols(t *testing.T) {
	srv, url := newFakeWS(t)
	w := NewStream(StreamConfig{
		APIKey: testKey, URL: url, Heartbeat: 10 * time.Millisecond, Coalesce: 10 * time.Millisecond,
		RetryMin: 60 * time.Millisecond, Logger: slog.New(slog.DiscardHandler),
	})
	for _, s := range []string{"VOD:XLON", "AAPL", "Eur/Usd"} {
		_ = w.Acquire(s)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go w.Run(ctx)
	if a, s := srv.next(t); a != "subscribe" || s != "AAPL,Eur/Usd,VOD:XLON" {
		t.Fatalf("got %s %s", a, s)
	}
	refuse := func() {
		srv.send(t, `{"event":"subscribe-status","status":"warning","success":[{"symbol":"EUR/USD","exchange":"PHYSICAL CURRENCY"}],"fails":[{"symbol":"VOD","exchange":"XLON"}]}`)
	}
	refuse()
	eventually(t, "refusal recorded", func() bool { return w.Stats().Refused == 1 && w.Stats().Subscribed == 2 })
	for range 2 { // only the refused symbol is sent again, and again after another refusal
		if a, s := srv.next(t); a != "subscribe" || s != "VOD:XLON" {
			t.Fatalf("retry: %s %s", a, s)
		}
		refuse()
	}
	// A tick proves the subscription, whatever the status said, and carries the rule's spelling.
	srv.send(t, `{"event":"price","symbol":"VOD","exchange":"XLON","timestamp":1765551600,"price":71.5}`)
	srv.send(t, `{"event":"price","symbol":"EUR/USD","timestamp":1765551600,"price":1.08}`)
	if a, b := <-w.Ticks(), <-w.Ticks(); a.Symbol != "VOD:XLON" || a.Price != 71.5 || b.Symbol != "Eur/Usd" {
		t.Fatalf("ticks %+v %+v", a, b)
	}
	if st := w.Stats(); st.Refused != 0 || st.Subscribed != 3 {
		t.Fatalf("stats %+v", st)
	}
	srv.quiet(t, 200*time.Millisecond)
}

func TestStreamRefusalOfReleasedSymbol(t *testing.T) {
	w := NewStream(StreamConfig{Logger: slog.New(slog.DiscardHandler)})
	_ = w.Acquire("NOSUCH")
	fail := []byte(`{"event":"subscribe-status","status":"error","success":null,"fails":[{"symbol":"NOSUCH"}]}`)
	w.handle(fail)
	if w.Stats().Refused != 1 {
		t.Fatal("refusal not recorded")
	}
	w.Release("NOSUCH")
	w.handle(fail)
	if st := w.Stats(); st.Refused != 0 || len(w.feed) != 0 {
		t.Fatalf("a released symbol is still tracked: %+v feed %v", st, w.feed)
	}
}
