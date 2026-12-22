// Package marketdatatest provides in-memory fakes of the marketdata interfaces for tests.
package marketdatatest

import (
	"context"
	"encoding/json"
	"sync"

	"hackathon-backend/app/marketdata"
)

// Client is a fake marketdata.Client backed by maps. Missing entries return
// marketdata.ErrNoData. Calls counts requests per method for credit assertions.
type Client struct {
	mu         sync.Mutex
	Series     map[string][]marketdata.Candle         // key: symbol + "|" + interval
	Endpoints  map[string]json.RawMessage             // key: endpoint + "|" + symbol
	Indicators map[string][]marketdata.IndicatorPoint // key: symbol + "|" + name + "|" + interval
	Err        error                                  // if set, every call returns it
	Calls      map[string]int
}

// NewClient returns an empty fake client.
func NewClient() *Client {
	return &Client{
		Series:     map[string][]marketdata.Candle{},
		Endpoints:  map[string]json.RawMessage{},
		Indicators: map[string][]marketdata.IndicatorPoint{},
		Calls:      map[string]int{},
	}
}

func (c *Client) count(name string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.Calls[name]++
	return c.Err
}

// TimeSeries implements marketdata.Client.
func (c *Client) TimeSeries(_ context.Context, _ marketdata.Priority, symbol string, iv marketdata.Interval, outputsize int) ([]marketdata.Candle, error) {
	if err := c.count("time_series"); err != nil {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	s, ok := c.Series[symbol+"|"+string(iv)]
	if !ok {
		return nil, marketdata.ErrNoData
	}
	if len(s) > outputsize {
		s = s[len(s)-outputsize:]
	}
	return append([]marketdata.Candle(nil), s...), nil
}

// Endpoint implements marketdata.Client.
func (c *Client) Endpoint(_ context.Context, _ marketdata.Priority, endpoint, symbol string) (json.RawMessage, error) {
	if err := c.count(endpoint); err != nil {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	b, ok := c.Endpoints[endpoint+"|"+symbol]
	if !ok {
		return nil, marketdata.ErrNoData
	}
	return b, nil
}

// Indicator implements marketdata.Client.
func (c *Client) Indicator(_ context.Context, _ marketdata.Priority, symbol, name string, iv marketdata.Interval, _ map[string]string, outputsize int) ([]marketdata.IndicatorPoint, error) {
	if err := c.count("indicator:" + name); err != nil {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	s, ok := c.Indicators[symbol+"|"+name+"|"+string(iv)]
	if !ok {
		return nil, marketdata.ErrNoData
	}
	if len(s) > outputsize {
		s = s[len(s)-outputsize:]
	}
	return append([]marketdata.IndicatorPoint(nil), s...), nil
}

// Stream is a fake marketdata.Stream. Push ticks with Send.
type Stream struct {
	mu   sync.Mutex
	Cap  int // 0 = unlimited
	Refs map[string]int
	ch   chan marketdata.Tick
}

// NewStream returns a fake stream with a buffered tick channel.
func NewStream(capacity int) *Stream {
	return &Stream{Cap: capacity, Refs: map[string]int{}, ch: make(chan marketdata.Tick, 1024)}
}

// Acquire implements marketdata.Stream.
func (s *Stream) Acquire(symbol string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.Refs[symbol] == 0 && s.Cap > 0 && len(s.Refs) >= s.Cap {
		return marketdata.ErrCapacity
	}
	s.Refs[symbol]++
	return nil
}

// Release implements marketdata.Stream.
func (s *Stream) Release(symbol string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.Refs[symbol]--; s.Refs[symbol] <= 0 {
		delete(s.Refs, symbol)
	}
}

// Ticks implements marketdata.Stream.
func (s *Stream) Ticks() <-chan marketdata.Tick { return s.ch }

// Send delivers a tick to the stream's consumer.
func (s *Stream) Send(t marketdata.Tick) { s.ch <- t }
