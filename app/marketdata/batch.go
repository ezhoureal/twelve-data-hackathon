package marketdata

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

const (
	// MaxBatch is the API's limit of symbols in one /time_series or indicator request, which costs
	// one credit however many symbols it has. Fundamentals endpoints take one symbol only.
	MaxBatch = 120
	// batchLinger is how long a new batch waits for company before it asks for a credit, so that a
	// burst of callers (a daily pass, a backtest, a restart) shares requests from the first one.
	batchLinger = 5 * time.Millisecond
)

// batcher joins concurrent calls that differ only in their symbol into one request.
type batcher struct {
	s    *Service
	mu   sync.Mutex
	open map[string]*batch // by path and query without the symbol; still accepting symbols
}

// batch is one shared request. It accepts symbols until its credit is granted or it is full.
type batch struct {
	key     string
	path    string
	query   url.Values // without the symbol
	f       *flight    // the request's own flight: its lane follows the best lane of its members
	members []*batchMember
	sealed  bool // the request is being sent: members no longer leave
}

type batchMember struct {
	f      *flight
	symbol string
	done   chan struct{}
	body   []byte
	err    error
}

func newBatcher(s *Service) *batcher { return &batcher{s: s, open: map[string]*batch{}} }

// call is Service.call for an endpoint that takes several symbols: q's symbol shares a request
// with the other symbols asked for at about the same time. It returns that symbol's own response,
// in the shape of a single-symbol request, or its own error.
func (b *batcher) call(f *flight, path string, q url.Values) ([]byte, error) {
	symbol := q.Get("symbol")
	if symbol == "" || strings.Contains(symbol, ",") {
		return b.s.call(f, path, q)
	}
	m := &batchMember{f: f, symbol: symbol, done: make(chan struct{})}
	rest := url.Values{}
	for k, v := range q {
		if k != "symbol" {
			rest[k] = v
		}
	}
	key := path + "?" + rest.Encode()

	b.mu.Lock()
	g := b.open[key]
	if g == nil {
		ctx, cancel := context.WithCancel(context.Background())
		g = &batch{key: key, path: path, query: rest, f: &flight{ctx: ctx, cancel: cancel, prio: Background}}
		b.open[key] = g
		go b.run(g)
	}
	g.members = append(g.members, m)
	if len(g.members) == MaxBatch {
		delete(b.open, key)
	}
	b.mu.Unlock()
	b.s.flights.ride(f, g.f)

	select {
	case <-m.done:
		return m.body, m.err
	case <-f.ctx.Done():
		if b.leave(g, m) {
			return nil, f.ctx.Err()
		}
		<-m.done // already sent: keep the answer, its credit is spent
		return m.body, m.err
	}
}

// leave removes m from a batch that has not been sent; the last one out cancels the batch, which
// then costs nothing.
func (b *batcher) leave(g *batch, m *batchMember) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if g.sealed {
		return false
	}
	for i, x := range g.members {
		if x == m {
			g.members = append(g.members[:i], g.members[i+1:]...)
			break
		}
	}
	if len(g.members) == 0 {
		b.closeLocked(g)
		g.f.cancel()
	}
	return true
}

func (b *batcher) closeLocked(g *batch) {
	if b.open[g.key] == g {
		delete(b.open, g.key)
	}
}

// seal closes the batch to newcomers and leavers and returns its members.
func (b *batcher) seal(g *batch) []*batchMember {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.closeLocked(g)
	g.sealed = true
	return g.members
}

func (b *batcher) run(g *batch) {
	defer g.f.cancel()
	select {
	case <-time.After(batchLinger):
	case <-g.f.ctx.Done():
	}
	var members []*batchMember
	body, err := b.s.send(g.f, g.path, func() url.Values {
		if members == nil {
			members = b.seal(g)
		}
		return withSymbols(g.query, members)
	})
	if members == nil {
		members = b.seal(g) // canceled or refused before it was sent
	}
	if len(members) == 0 {
		return
	}
	if len(members) == 1 {
		m := members[0]
		m.body, m.err = body, err
		close(m.done)
		return
	}
	var bySymbol map[string]json.RawMessage
	if err == nil {
		if err = json.Unmarshal(body, &bySymbol); err != nil {
			err = fmt.Errorf("decode twelve data batch: %w", err)
		}
	}
	var apiErr *apiError
	split := errors.As(err, &apiErr) && (apiErr.noData() || apiErr.Code == http.StatusRequestURITooLong)
	for _, m := range members {
		raw, ok := bySymbol[m.symbol]
		switch {
		case split || (err == nil && !ok):
			// The request as a whole was refused, or this symbol is not in the answer. Neither says
			// anything about the symbol itself, so ask for it alone.
			go func() {
				m.body, m.err = b.s.call(m.f, g.path, withSymbols(g.query, []*batchMember{m}))
				close(m.done)
			}()
			continue
		case err != nil:
			m.err = err
		default:
			if e := parseAPIError(http.StatusOK, raw); e != nil {
				m.err = e
			} else {
				m.body = raw
			}
		}
		close(m.done)
	}
}

func withSymbols(q url.Values, members []*batchMember) url.Values {
	out := url.Values{}
	for k, v := range q {
		out[k] = v
	}
	syms := make([]string, len(members))
	for i, m := range members {
		syms[i] = m.symbol
	}
	out.Set("symbol", strings.Join(syms, ","))
	return out
}
