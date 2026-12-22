// Package marketdata is the only way the engine talks to Twelve Data: REST through a
// credit scheduler, and the WebSocket price stream.
//
// This file is the cross-module contract (docs/design/00-contracts.md). Other packages
// depend only on these types and interfaces; the implementation lives beside it.
package marketdata

import (
	"context"
	"encoding/json"
	"errors"
	"time"
)

// Interval is a candle interval in Twelve Data spelling.
type Interval string

// Intervals the engine supports.
const (
	Min1  Interval = "1min"
	Min5  Interval = "5min"
	Hour1 Interval = "1h"
	Day1  Interval = "1day"
)

// Duration returns the length of an intraday interval, or 0 for 1day.
func (iv Interval) Duration() time.Duration {
	switch iv {
	case Min1:
		return time.Minute
	case Min5:
		return 5 * time.Minute
	case Hour1:
		return time.Hour
	default:
		return 0
	}
}

// Tick is one price update, live from the WebSocket or from POST /eval/ticks.
type Tick struct {
	Symbol string
	Price  float64
	// At is the moment of the price: the arrival time for live ticks (the WebSocket stamps
	// events with their minute, not their moment), the given timestamp for /eval/ticks.
	// It is the tick's triggered_at.
	At time.Time
	// Minute is the minute the feed says the price belongs to; it picks the candle. An event
	// for a minute older than the newest one seen corrects that closed candle's close.
	// Zero for /eval/ticks, where At picks the candle.
	Minute time.Time
}

// Candle is one OHLCV bar. Intraday Start is in UTC; daily Start carries the
// exchange timezone, since only its date matters (ruling L8).
type Candle struct {
	Start                          time.Time
	Open, High, Low, Close, Volume float64
}

// IndicatorPoint is one bar of a Twelve Data indicator response, keyed by the
// API's output names ("rsi", "macd_signal", "lower_band", ...).
type IndicatorPoint struct {
	Start  time.Time
	Values map[string]float64
}

// Priority is the scheduler lane of a REST call (D10). Lower runs first.
type Priority int

// Scheduler lanes.
const (
	Interactive Priority = iota // backtest, rule create
	Warmup                      // stream warm-up, restart gap backfill
	Background                  // scheduled daily refresh, fundamentals, news
)

// ErrCapacity is returned by Stream.Acquire when the WebSocket symbol cap (D11) is reached.
var ErrCapacity = errors.New("websocket symbol limit reached")

// ErrNoData means the API has no such data for the symbol (for example earnings for an
// ETF). Callers treat it as "path missing" (False), unlike other errors (Unknown).
var ErrNoData = errors.New("no data for symbol")

// Client is the credit-scheduled REST client. Every method blocks until the call is
// served from cache or the API, ctx is done, or the call fails.
type Client interface {
	// TimeSeries returns up to outputsize bars, oldest first, including the bar in progress.
	TimeSeries(ctx context.Context, p Priority, symbol string, iv Interval, outputsize int) ([]Candle, error)
	// Endpoint returns the raw JSON body of a per-symbol endpoint such as "statistics",
	// "earnings" or the news endpoint, cached per the endpoint's freshness policy.
	Endpoint(ctx context.Context, p Priority, endpoint, symbol string) (json.RawMessage, error)
	// Indicator calls the Twelve Data indicator endpoint `name` (ruling L11), oldest first.
	Indicator(ctx context.Context, p Priority, symbol, name string, iv Interval, params map[string]string, outputsize int) ([]IndicatorPoint, error)
}

// Stream is the WebSocket price stream. Acquire and Release never block (they are
// called from the engine loop); subscriptions are refcounted per symbol.
type Stream interface {
	Acquire(symbol string) error // ErrCapacity when the cap would be exceeded
	Release(symbol string)
	Ticks() <-chan Tick
}
