package marketdata

import (
	"context"
	"sync"
)

// flight is one deduplicated upstream call shared by every caller with the same key.
type flight struct {
	ctx     context.Context // canceled when the last waiter leaves before the request was sent
	cancel  context.CancelFunc
	prio    Priority
	waiters int
	t       *ticket // queued ticket, nil when none
	sent    bool    // an HTTP request is in progress; it is never abandoned
	batch   *flight // the shared request this call rides on, nil when none
	done    chan struct{}
	val     any
	err     error
}

// flights is a singleflight group that knows about the scheduler: a joining caller with a better
// lane raises the queued ticket, and a queued call whose callers all left is dropped for free.
// (golang.org/x/sync/singleflight can do neither.)
type flights struct {
	sched *scheduler
	mu    sync.Mutex
	m     map[string]*flight
}

func newFlights(s *scheduler) *flights {
	return &flights{sched: s, m: map[string]*flight{}}
}

// do runs fn once per key among concurrent callers and returns its result to each of them. A
// caller whose ctx ends returns ctx.Err() at once.
func (g *flights) do(ctx context.Context, p Priority, key string, fn func(f *flight) (any, error)) (any, error) {
	p = clampLane(p)
	g.mu.Lock()
	f, ok := g.m[key]
	if ok {
		f.waiters++
		if p < f.prio {
			g.raiseLocked(f, p)
		}
	} else {
		fctx, cancel := context.WithCancel(context.Background())
		f = &flight{ctx: fctx, cancel: cancel, prio: p, waiters: 1, done: make(chan struct{})}
		g.m[key] = f
		go func() {
			v, err := fn(f)
			g.mu.Lock()
			if g.m[key] == f {
				delete(g.m, key)
			}
			f.val, f.err = v, err
			g.mu.Unlock()
			cancel()
			close(f.done)
		}()
	}
	g.mu.Unlock()

	select {
	case <-f.done:
		return f.val, f.err
	case <-ctx.Done():
		g.mu.Lock()
		f.waiters--
		if f.waiters == 0 && !f.sent {
			// Nobody wants the answer and nothing was spent yet: leave the queue. A later caller
			// starts a fresh flight.
			if g.m[key] == f {
				delete(g.m, key)
			}
			f.cancel()
		}
		g.mu.Unlock()
		return nil, ctx.Err()
	}
}

// raiseLocked moves f, and the shared request it rides on, to a better lane.
func (g *flights) raiseLocked(f *flight, p Priority) {
	for ; f != nil; f = f.batch {
		if p >= f.prio {
			continue
		}
		f.prio = p
		if f.t != nil {
			g.sched.raise(f.t, p)
		}
	}
}

// ride ties f to the shared request that will answer it.
func (g *flights) ride(f, batch *flight) {
	g.mu.Lock()
	defer g.mu.Unlock()
	f.batch = batch
	g.raiseLocked(batch, f.prio)
}

// acquire queues the flight for one credit and waits for it.
func (g *flights) acquire(f *flight, front bool) error {
	g.mu.Lock()
	if err := f.ctx.Err(); err != nil {
		g.mu.Unlock()
		return err
	}
	t := &ticket{lane: f.prio}
	f.t = t
	g.mu.Unlock()

	err := g.sched.enqueue(t, front)
	if err == nil {
		err = g.sched.wait(f.ctx, t)
	}
	g.mu.Lock()
	f.t = nil
	if err == nil {
		f.sent = true
	}
	g.mu.Unlock()
	return err
}

// finished marks the end of one HTTP attempt.
func (g *flights) finished(f *flight) {
	g.mu.Lock()
	f.sent = false
	g.mu.Unlock()
}
