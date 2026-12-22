package marketdata

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// ErrUnavailable wraps Twelve Data errors that are not "no data" (bad request, plan limits, ...).
var ErrUnavailable = errors.New("twelve data request failed")

// apiError is a Twelve Data error, from the HTTP status or a {"status":"error"} body.
type apiError struct {
	Code    int
	Message string
}

func (e *apiError) Error() string { return fmt.Sprintf("twelve data %d: %s", e.Code, e.Message) }
func (e *apiError) Unwrap() error {
	if e.noData() {
		return ErrNoData
	}
	return ErrUnavailable
}

// noData reports whether the API rejected the request for this symbol (400/404: unknown
// symbol, indicator or parameter, or no such data). Callers see ErrNoData wrapped with the API's
// reason, so a backtest can answer 400 instead of 503.
func (e *apiError) noData() bool {
	return e.Code == http.StatusNotFound || e.Code == http.StatusBadRequest
}

func (e *apiError) retryable() bool { return e.Code >= 500 }

// parseAPIError returns the error carried by a response, or nil for a normal body.
func parseAPIError(status int, body []byte) *apiError {
	var eb struct {
		Status  string          `json:"status"`
		Code    json.RawMessage `json:"code"`
		Message string          `json:"message"`
	}
	isObj := len(body) > 0 && body[0] == '{'
	if isObj {
		_ = json.Unmarshal(body, &eb)
	}
	code := 0
	if len(eb.Code) > 0 {
		code, _ = strconv.Atoi(strings.Trim(string(eb.Code), `"`))
	}
	switch {
	case status != http.StatusOK:
		if code == 0 {
			code = status
		}
	case eb.Status == "error":
		if code == 0 {
			code = http.StatusBadRequest
		}
	default:
		return nil
	}
	msg := eb.Message
	if msg == "" {
		msg = http.StatusText(code)
	}
	return &apiError{Code: code, Message: msg}
}

const maxBody = 32 << 20

// call performs one GET through the credit scheduler: it waits for a credit, sends the request,
// syncs credit headers, waits for the next minute on 429, and retries 5xx/network errors twice.
// The API key travels in the Authorization header, never in the URL (url.Error prints URLs).
func (s *Service) call(f *flight, path string, q url.Values) ([]byte, error) {
	return s.send(f, path, func() url.Values { return q })
}

// send is call with a query that is built once the credit is granted.
func (s *Service) send(f *flight, path string, query func() url.Values) ([]byte, error) {
	retries := 0
	front := false
	for {
		if err := s.flights.acquire(f, front); err != nil {
			return nil, err
		}
		front = false
		q := query()
		body, status, hdr, err := s.get(f.ctx, path, q)
		s.flights.finished(f)
		if hdr != nil {
			s.observe(hdr)
		}
		var apiErr *apiError
		if err == nil {
			apiErr = parseAPIError(status, body)
		}
		switch {
		case err == nil && apiErr == nil:
			return body, nil
		case apiErr != nil && apiErr.Code == http.StatusTooManyRequests:
			s.log.Warn("twelve data 429: waiting for the next minute", "path", path, "symbol", logSymbols(q))
			s.sched.rateLimited()
			front = true
			continue
		case apiErr != nil && !apiErr.retryable():
			if apiErr.Code == http.StatusUnauthorized || apiErr.Code == http.StatusForbidden {
				s.log.Error("twelve data refused the request", "path", path, "symbol", logSymbols(q), "code", apiErr.Code, "msg", apiErr.Message)
			}
			return nil, apiErr
		}
		if err == nil {
			err = apiErr
		}
		if retries >= 2 {
			return nil, err
		}
		retries++
		s.log.Warn("twelve data call failed, retrying", "path", path, "symbol", logSymbols(q), "attempt", retries, "err", err)
		select {
		case <-s.clock.After(time.Duration(2*retries-1) * time.Second): // 1s, 3s
		case <-f.ctx.Done():
			return nil, f.ctx.Err()
		}
	}
}

// logSymbols shortens the symbol list of a batch for logs.
func logSymbols(q url.Values) string {
	first, rest, more := strings.Cut(q.Get("symbol"), ",")
	if !more {
		return first
	}
	return fmt.Sprintf("%s and %d more", first, strings.Count(rest, ",")+1)
}

func (s *Service) get(fctx context.Context, path string, q url.Values) ([]byte, int, http.Header, error) {
	// A sent request is never abandoned when callers leave: its credit is spent, so cache the result.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(fctx), s.timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.base+path+"?"+q.Encode(), nil)
	if err != nil {
		return nil, 0, nil, err
	}
	if s.key != "" {
		req.Header.Set("Authorization", "apikey "+s.key)
	}
	resp, err := s.http.Do(req)
	if err != nil {
		return nil, 0, nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxBody))
	if err != nil {
		return nil, 0, resp.Header, err
	}
	return body, resp.StatusCode, resp.Header, nil
}

func (s *Service) observe(h http.Header) {
	used, errU := strconv.Atoi(strings.TrimSpace(h.Get("api-credits-used")))
	left, errL := strconv.Atoi(strings.TrimSpace(h.Get("api-credits-left")))
	if errU != nil && errL != nil {
		return
	}
	s.sched.observe(used, left, errU == nil, errL == nil)
}
