package marketdata

import (
	"strings"
	"time"
	_ "time/tzdata" // daily bars are parsed in the exchange timezone; slim containers lack zoneinfo
)

// AssetClass decides when a symbol's daily bar closes.
type AssetClass int

// Asset classes.
const (
	Stock  AssetClass = iota // US session: daily close 16:00 America/New_York, Mon–Fri
	Crypto                   // every calendar day, close 00:00 UTC
	Forex                    // every calendar day per the API, close 00:00 UTC
)

func (c AssetClass) String() string {
	switch c {
	case Crypto:
		return "crypto"
	case Forex:
		return "forex"
	default:
		return "stock"
	}
}

// fiat holds ISO 4217 codes (plus spot metals) that make an "A/B" pair forex rather than crypto.
var fiat = map[string]bool{
	"USD": true, "EUR": true, "JPY": true, "GBP": true, "AUD": true, "CAD": true, "CHF": true,
	"CNY": true, "CNH": true, "HKD": true, "NZD": true, "SEK": true, "NOK": true, "DKK": true,
	"SGD": true, "KRW": true, "INR": true, "MXN": true, "BRL": true, "ZAR": true, "TRY": true,
	"RUB": true, "PLN": true, "CZK": true, "HUF": true, "ILS": true, "THB": true, "TWD": true,
	"IDR": true, "MYR": true, "PHP": true, "AED": true, "SAR": true, "QAR": true, "KWD": true,
	"BHD": true, "OMR": true, "EGP": true, "NGN": true, "KES": true, "CLP": true, "COP": true,
	"PEN": true, "ARS": true, "VND": true, "PKR": true, "RON": true, "BGN": true, "ISK": true,
	"XAU": true, "XAG": true, "XPT": true, "XPD": true,
}

// AssetClassOf classifies a symbol by its spelling: no "/" is a US stock or fund; a pair of fiat
// codes (or spot metals) is forex; any other pair is crypto. It is the single source of truth for
// daily-bar closing (DailyBarClosed) and the daily refresh schedule (LastDailyClose/NextDailyClose).
func AssetClassOf(symbol string) AssetClass {
	base, quote, ok := strings.Cut(strings.ToUpper(symbol), "/")
	if !ok {
		return Stock
	}
	if fiat[base] && fiat[quote] {
		return Forex
	}
	return Crypto
}

var newYork = mustLoad("America/New_York")

func mustLoad(name string) *time.Location {
	loc, err := time.LoadLocation(name)
	if err != nil {
		panic(err)
	}
	return loc
}

// StockCloseGrace is added to the 16:00 ET session close before a US stock's daily bar counts as
// closed: the API publishes the final bar a few minutes after the bell (post-close prints).
const StockCloseGrace = 15 * time.Minute

// stockClose is the moment the daily bar of the US-session date (y, m, d) counts as closed.
func stockClose(y int, m time.Month, d int) time.Time {
	return time.Date(y, m, d, 16, 0, 0, 0, newYork).Add(StockCloseGrace)
}

// DailyBarClosed reports whether the daily bar starting at barStart (its date, in the exchange
// timezone as TimeSeries returns it) is closed at now. Crypto/forex: from the next 00:00 UTC.
// US stocks: from 16:00 ET + StockCloseGrace on the bar's date.
func DailyBarClosed(symbol string, barStart, now time.Time) bool {
	y, m, d := barStart.Date()
	if AssetClassOf(symbol) != Stock {
		return !now.Before(time.Date(y, m, d+1, 0, 0, 0, 0, time.UTC))
	}
	return !now.Before(stockClose(y, m, d))
}

// LastDailyClose returns the latest moment ≤ now at which a daily bar of class c closed.
func LastDailyClose(c AssetClass, now time.Time) time.Time {
	if c != Stock {
		u := now.UTC()
		return time.Date(u.Year(), u.Month(), u.Day(), 0, 0, 0, 0, time.UTC)
	}
	t := now.In(newYork)
	d := stockClose(t.Year(), t.Month(), t.Day())
	if d.After(t) {
		d = d.AddDate(0, 0, -1)
	}
	for d.Weekday() == time.Saturday || d.Weekday() == time.Sunday {
		d = d.AddDate(0, 0, -1)
	}
	return d
}

// NextDailyClose returns the first moment > now at which a daily bar of class c closes.
func NextDailyClose(c AssetClass, now time.Time) time.Time {
	if c != Stock {
		return LastDailyClose(c, now).AddDate(0, 0, 1)
	}
	d := LastDailyClose(c, now).AddDate(0, 0, 1)
	for d.Weekday() == time.Saturday || d.Weekday() == time.Sunday {
		d = d.AddDate(0, 0, 1)
	}
	return d
}

// expectedDate is the date ("2006-01-02") of the bar that closed at the close point cp.
func expectedDate(c AssetClass, cp time.Time) string {
	if c != Stock {
		return cp.AddDate(0, 0, -1).Format(time.DateOnly)
	}
	return cp.In(newYork).Format(time.DateOnly)
}
