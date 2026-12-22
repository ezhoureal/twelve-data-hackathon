package marketdata

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
)

// StreamConfig configures the WebSocket price stream.
type StreamConfig struct {
	APIKey     string        // TWELVEDATA_API_KEY; sent as the X-TD-APIKEY header, never in the URL
	URL        string        // default wss://ws.twelvedata.com/v1/quotes/price
	MaxSymbols int           // default 1500 (plan cap, D11)
	Buffer     int           // Ticks() channel capacity, default 8192
	QueueSize  int           // FIFO in front of the channel, default 65536
	Heartbeat  time.Duration // app heartbeat and protocol ping period, default 10s
	PingWait   time.Duration // pong deadline, default 5s
	Coalesce   time.Duration // wait after a change before (un)subscribing, default 50ms
	BatchSize  int           // symbols per subscribe message, default 500
	RetryMin   time.Duration // first retry of a refused symbol, doubling up to RetryMax; default 30s
	RetryMax   time.Duration // default 10m
	Clock      Clock
	Logger     *slog.Logger
}

// StreamStats is a snapshot for logs and health checks.
type StreamStats struct {
	Symbols     int       // symbols with refs > 0
	Subscribed  int       // symbols sent on the current connection and not refused
	Refused     int       // symbols the server refused, waiting for a retry
	Connected   bool      // a connection is open
	Reconnects  uint64    // sessions started after the first
	Conflated   uint64    // ticks dropped by conflation (engine too slow)
	LastMessage time.Time // last frame from the server
}

// WSStream implements Stream over one Twelve Data WebSocket connection.
type WSStream struct {
	cfg StreamConfig
	log *slog.Logger

	mu   sync.Mutex
	refs map[string]int  // desired set
	sent map[string]bool // subscribed on the current connection
	// feed maps the feed's name of a symbol (feedKey) to the wanted spellings of it: the feed
	// answers AAPL with exchange NASDAQ for AAPL:NASDAQ, and EUR/USD for Eur/Usd.
	feed    map[string][]string
	refused map[string]*refusal // on the current connection
	kick    chan struct{}

	q   *tickQueue
	out chan Tick

	connected  atomic.Bool
	reconnects atomic.Uint64
	lastMsg    atomic.Int64
	sessions   atomic.Uint64
}

// refusal is the retry state of a symbol the server refused to subscribe.
type refusal struct {
	tries int
	next  time.Time
}

var _ Stream = (*WSStream)(nil)

// NewStream builds the stream. Call Run to connect; Acquire/Release work before that.
func NewStream(cfg StreamConfig) *WSStream {
	if cfg.URL == "" {
		cfg.URL = "wss://ws.twelvedata.com/v1/quotes/price"
	}
	if cfg.MaxSymbols <= 0 {
		cfg.MaxSymbols = 1500
	}
	if cfg.Buffer <= 0 {
		cfg.Buffer = 8192
	}
	if cfg.QueueSize <= 0 {
		cfg.QueueSize = 65536
	}
	if cfg.Heartbeat <= 0 {
		cfg.Heartbeat = 10 * time.Second
	}
	if cfg.PingWait <= 0 {
		cfg.PingWait = 5 * time.Second
	}
	if cfg.Coalesce <= 0 {
		cfg.Coalesce = 50 * time.Millisecond
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 500
	}
	if cfg.RetryMin <= 0 {
		cfg.RetryMin = 30 * time.Second
	}
	if cfg.RetryMax <= 0 {
		cfg.RetryMax = 10 * time.Minute
	}
	if cfg.Clock == nil {
		cfg.Clock = realClock{}
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &WSStream{
		cfg:     cfg,
		log:     cfg.Logger,
		refs:    map[string]int{},
		sent:    map[string]bool{},
		feed:    map[string][]string{},
		refused: map[string]*refusal{},
		kick:    make(chan struct{}, 1),
		q:       newTickQueue(cfg.QueueSize),
		out:     make(chan Tick, cfg.Buffer),
	}
}

// Acquire implements Stream. It never blocks.
func (w *WSStream) Acquire(symbol string) error {
	w.mu.Lock()
	n := w.refs[symbol]
	if n == 0 && len(w.refs) >= w.cfg.MaxSymbols {
		w.mu.Unlock()
		return fmt.Errorf("%w (%d symbols)", ErrCapacity, w.cfg.MaxSymbols)
	}
	w.refs[symbol] = n + 1
	if n == 0 {
		k := feedKey(symbol, "")
		w.feed[k] = append(w.feed[k], symbol)
	}
	w.mu.Unlock()
	if n == 0 {
		w.signal()
	}
	return nil
}

// Release implements Stream. It never blocks.
func (w *WSStream) Release(symbol string) {
	w.mu.Lock()
	n, ok := w.refs[symbol]
	if !ok {
		w.mu.Unlock()
		return
	}
	if n <= 1 {
		delete(w.refs, symbol)
		delete(w.refused, symbol)
		k := feedKey(symbol, "")
		w.feed[k] = slices.DeleteFunc(slices.Clone(w.feed[k]), func(s string) bool { return s == symbol })
		if len(w.feed[k]) == 0 {
			delete(w.feed, k)
		}
	} else {
		w.refs[symbol] = n - 1
	}
	w.mu.Unlock()
	if n <= 1 {
		w.signal()
	}
}

// Ticks implements Stream.
func (w *WSStream) Ticks() <-chan Tick { return w.out }

// Stats returns counters for logs and health checks.
func (w *WSStream) Stats() StreamStats {
	w.mu.Lock()
	st := StreamStats{Symbols: len(w.refs), Subscribed: len(w.sent), Refused: len(w.refused)}
	w.mu.Unlock()
	st.Connected = w.connected.Load()
	st.Reconnects = w.reconnects.Load()
	st.Conflated = w.q.dropped()
	if ns := w.lastMsg.Load(); ns != 0 {
		st.LastMessage = time.Unix(0, ns).UTC()
	}
	return st
}

// feedKey normalizes a symbol, or the feed's symbol and exchange, for lookups in WSStream.feed.
func feedKey(symbol, exchange string) string {
	if exchange != "" {
		symbol += ":" + exchange
	}
	return strings.ToUpper(symbol)
}

// wantedLocked returns the wanted spellings of what the feed calls symbol on exchange.
func (w *WSStream) wantedLocked(symbol, exchange string) []string {
	plain := w.feed[feedKey(symbol, "")]
	if exchange == "" {
		return plain
	}
	if exact := w.feed[feedKey(symbol, exchange)]; len(exact) > 0 {
		return append(slices.Clone(plain), exact...)
	}
	return plain
}

func (w *WSStream) signal() {
	select {
	case w.kick <- struct{}{}:
	default:
	}
}

func (w *WSStream) wanted() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.refs) > 0
}

// Run keeps one connection alive while any symbol is wanted, until ctx ends.
func (w *WSStream) Run(ctx context.Context) {
	go w.q.forward(ctx, w.out)
	backoff := 500 * time.Millisecond
	for ctx.Err() == nil {
		if !w.wanted() {
			select {
			case <-w.kick:
				continue
			case <-ctx.Done():
				return
			}
		}
		if w.sessions.Add(1) > 1 {
			w.reconnects.Add(1)
		}
		start := w.cfg.Clock.Now()
		err := w.session(ctx)
		w.connected.Store(false)
		if ctx.Err() != nil {
			return
		}
		if w.cfg.Clock.Now().Sub(start) > time.Minute {
			backoff = 500 * time.Millisecond
		}
		wait := time.Duration(float64(backoff) * (0.8 + 0.4*rand.Float64()))
		w.log.Warn("websocket disconnected, reconnecting", "err", err, "in", wait.Round(time.Millisecond))
		select {
		case <-w.cfg.Clock.After(wait):
		case <-ctx.Done():
			return
		}
		backoff = min(backoff*2, 10*time.Second)
	}
}

// session runs one connection: subscribe the desired set, keep it in sync, heartbeat, and
// return on any error (the caller reconnects and the whole set is resubscribed).
func (w *WSStream) session(ctx context.Context) error {
	dctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	conn, _, err := websocket.Dial(dctx, w.cfg.URL, &websocket.DialOptions{
		HTTPHeader: http.Header{"X-TD-APIKEY": {w.cfg.APIKey}},
	})
	cancel()
	if err != nil {
		return fmt.Errorf("dial: %w", err)
	}
	defer conn.CloseNow()
	conn.SetReadLimit(1 << 20)
	w.connected.Store(true)
	w.mu.Lock()
	clear(w.sent)
	clear(w.refused)
	w.mu.Unlock()

	sctx, scancel := context.WithCancel(ctx)
	defer scancel()
	readErr := make(chan error, 1)
	go func() { readErr <- w.read(sctx, conn) }()

	if err := w.sync(sctx, conn); err != nil {
		return err
	}
	hb := w.cfg.Clock.After(w.cfg.Heartbeat)
	for {
		select {
		case <-ctx.Done():
			_ = conn.Close(websocket.StatusNormalClosure, "shutdown")
			return ctx.Err()
		case err := <-readErr:
			return fmt.Errorf("read: %w", err)
		case <-w.kick:
			select { // coalesce a burst of Acquire/Release
			case <-w.cfg.Clock.After(w.cfg.Coalesce):
			case <-ctx.Done():
				return ctx.Err()
			}
			if err := w.sync(sctx, conn); err != nil {
				return err
			}
		case <-hb:
			if err := w.write(sctx, conn, map[string]any{"action": "heartbeat"}); err != nil {
				return err
			}
			pctx, pcancel := context.WithTimeout(sctx, w.cfg.PingWait)
			err := conn.Ping(pctx)
			pcancel()
			if err != nil {
				return fmt.Errorf("ping: %w", err)
			}
			if err := w.sync(sctx, conn); err != nil { // refused symbols that are due again
				return err
			}
			hb = w.cfg.Clock.After(w.cfg.Heartbeat)
		}
	}
}

func (w *WSStream) write(ctx context.Context, conn *websocket.Conn, msg any) error {
	b, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	wctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := conn.Write(wctx, websocket.MessageText, b); err != nil {
		return fmt.Errorf("write: %w", err)
	}
	return nil
}

// sync sends unsubscribe/subscribe messages for the difference between the desired set and
// what this connection has been sent, in batches. A refused symbol is left out until its retry.
func (w *WSStream) sync(ctx context.Context, conn *websocket.Conn) error {
	now := w.cfg.Clock.Now()
	w.mu.Lock()
	var add, del []string
	for s := range w.refs {
		if r := w.refused[s]; !w.sent[s] && (r == nil || !now.Before(r.next)) {
			add = append(add, s)
		}
	}
	for s := range w.sent {
		if w.refs[s] == 0 {
			del = append(del, s)
		}
	}
	w.mu.Unlock()
	slices.Sort(add)
	slices.Sort(del)
	for _, b := range batches(del, w.cfg.BatchSize) {
		if err := w.write(ctx, conn, subMsg("unsubscribe", b)); err != nil {
			return err
		}
		w.mu.Lock()
		for _, s := range b {
			delete(w.sent, s)
		}
		w.mu.Unlock()
	}
	for _, b := range batches(add, w.cfg.BatchSize) {
		w.mu.Lock()
		for _, s := range b { // before the write: the refusal may arrive right after it
			w.sent[s] = true
		}
		w.mu.Unlock()
		if err := w.write(ctx, conn, subMsg("subscribe", b)); err != nil {
			return err
		}
	}
	if len(add)+len(del) > 0 {
		w.log.Info("websocket subscriptions synced", "subscribed", len(add), "unsubscribed", len(del))
	}
	return nil
}

func subMsg(action string, symbols []string) map[string]any {
	return map[string]any{"action": action, "params": map[string]any{"symbols": strings.Join(symbols, ",")}}
}

func batches(xs []string, n int) [][]string {
	var out [][]string
	for len(xs) > 0 {
		k := min(n, len(xs))
		out = append(out, xs[:k])
		xs = xs[k:]
	}
	return out
}

// wsEvent covers the server messages we read. Numbers are raw because the feed has sent both
// JSON numbers and numeric strings.
type wsEvent struct {
	Event     string            `json:"event"`
	Symbol    string            `json:"symbol"`
	Exchange  string            `json:"exchange"`
	Price     json.RawMessage   `json:"price"`
	Timestamp json.RawMessage   `json:"timestamp"`
	Status    string            `json:"status"`
	Message   string            `json:"message"`
	Success   []json.RawMessage `json:"success"`
	Fails     []json.RawMessage `json:"fails"`
}

func (w *WSStream) read(ctx context.Context, conn *websocket.Conn) error {
	for {
		_, data, err := conn.Read(ctx)
		if err != nil {
			return err
		}
		w.lastMsg.Store(w.cfg.Clock.Now().UnixNano())
		w.handle(data)
	}
}

func (w *WSStream) handle(data []byte) {
	var ev wsEvent
	if err := json.Unmarshal(data, &ev); err != nil {
		w.log.Debug("websocket: undecodable frame", "err", err)
		return
	}
	switch ev.Event {
	case "price":
		t, err := parseTick(ev)
		if err == nil {
			// The feed's timestamp is the minute the price belongs to; the moment of the
			// price is its arrival (organisers' Q&A). Both are kept.
			t.Minute, t.At = t.At, w.cfg.Clock.Now().UTC()
		}
		if err != nil {
			w.log.Debug("websocket: bad price event", "symbol", ev.Symbol, "err", err)
			return
		}
		w.mu.Lock()
		wanted := w.wantedLocked(ev.Symbol, ev.Exchange)
		if len(w.refused) > 0 {
			w.acceptLocked(wanted)
		}
		w.mu.Unlock()
		for _, s := range wanted {
			t.Symbol = s
			if w.q.Push(t) {
				if n := w.q.dropped(); n == 1 || n%10000 == 0 {
					w.log.Warn("tick backlog full: conflating ticks per symbol", "dropped_total", n)
				}
			}
		}
	case "subscribe-status":
		w.subscribeStatus(ev)
	default:
		w.log.Debug("websocket event", "event", ev.Event, "status", ev.Status, "message", ev.Message)
	}
}

// subscribeStatus records which symbols the server took and schedules a retry for the others: a
// refusal can be temporary (the plan's symbol limit, a new listing).
func (w *WSStream) subscribeStatus(ev wsEvent) {
	now := w.cfg.Clock.Now()
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, raw := range ev.Success {
		w.acceptLocked(w.wantedLocked(statusSymbol(raw)))
	}
	for _, raw := range ev.Fails {
		symbol, exchange := statusSymbol(raw)
		wanted := w.feed[feedKey(symbol, exchange)]
		if len(wanted) == 0 {
			wanted = w.feed[feedKey(symbol, "")]
		}
		if len(wanted) == 0 {
			w.log.Debug("websocket: subscription refused, no longer wanted", "symbol", symbol, "exchange", exchange)
		}
		for _, s := range wanted {
			r := w.refused[s]
			if r == nil {
				r = &refusal{}
				w.refused[s] = r
			}
			wait := min(w.cfg.RetryMin<<min(r.tries, 10), w.cfg.RetryMax)
			r.tries++
			r.next = now.Add(wait)
			delete(w.sent, s)
			w.log.Warn("websocket: subscription refused; its rules get no ticks", "symbol", s, "status", ev.Status, "tries", r.tries, "retry_in", wait)
		}
	}
}

// acceptLocked marks symbols as subscribed. A tick counts too: the server also "refuses" a symbol
// that this connection already has.
func (w *WSStream) acceptLocked(symbols []string) {
	for _, s := range symbols {
		if w.refused[s] != nil {
			delete(w.refused, s)
			w.sent[s] = true
			w.log.Info("websocket: refused symbol is streaming now", "symbol", s)
		}
	}
}

// statusSymbol reads an entry of a subscribe-status list: {"symbol", "exchange", ...} or a string.
func statusSymbol(raw json.RawMessage) (symbol, exchange string) {
	if json.Unmarshal(raw, &symbol) == nil {
		return symbol, ""
	}
	var o struct {
		Symbol   string `json:"symbol"`
		Exchange string `json:"exchange"`
	}
	_ = json.Unmarshal(raw, &o)
	return o.Symbol, o.Exchange
}

func rawNumber(raw json.RawMessage) string {
	return strings.Trim(strings.TrimSpace(string(raw)), `"`)
}

func parseTick(ev wsEvent) (Tick, error) {
	if ev.Symbol == "" {
		return Tick{}, errors.New("no symbol")
	}
	price, err := strconv.ParseFloat(rawNumber(ev.Price), 64)
	if err != nil {
		return Tick{}, fmt.Errorf("price: %w", err)
	}
	at, err := parseUnix(rawNumber(ev.Timestamp))
	if err != nil {
		return Tick{}, fmt.Errorf("timestamp: %w", err)
	}
	return Tick{Symbol: ev.Symbol, Price: price, At: at}, nil
}

// parseUnix parses UNIX seconds, keeping any fractional digits exactly; values above 1e12 are
// taken as milliseconds.
func parseUnix(s string) (time.Time, error) {
	whole, frac, _ := strings.Cut(s, ".")
	sec, err := strconv.ParseInt(whole, 10, 64)
	if err != nil {
		return time.Time{}, err
	}
	if sec > 1e12 {
		return time.UnixMilli(sec).UTC(), nil
	}
	var ns int64
	if frac != "" {
		if len(frac) > 9 {
			frac = frac[:9]
		}
		frac += strings.Repeat("0", 9-len(frac))
		if ns, err = strconv.ParseInt(frac, 10, 64); err != nil {
			return time.Time{}, err
		}
	}
	return time.Unix(sec, ns).UTC(), nil
}
