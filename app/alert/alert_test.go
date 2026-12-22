package alert

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"hackathon-backend/internal/httpx"
	"hackathon-backend/internal/store"
)

func init() { gin.SetMode(gin.TestMode) }

var base = time.Date(2026, 12, 12, 15, 0, 0, 0, time.UTC)

type response struct {
	Alerts []map[string]any `json:"alerts"`
	Error  string           `json:"error"`
}

// setup writes alerts for u1 detected at base+0s, +1s, +2s (rules r1, r2, r1) and one for u2.
func setup(t *testing.T) *gin.Engine {
	t.Helper()
	var clock atomic.Int64
	s, err := store.Open(context.Background(), filepath.Join(t.TempDir(), "alerts.db"), store.WriterOptions{
		Now:     func() time.Time { return time.Unix(0, clock.Load()) },
		OnFatal: func(err error) { t.Errorf("OnFatal: %v", err) },
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	for i, a := range []store.Alert{
		{RuleID: "r1", UserID: "u1", Symbol: "EVAL:A", TriggeredAt: base.Add(480 * time.Millisecond), Values: json.RawMessage(`{"price":1.0852}`)},
		{RuleID: "r2", UserID: "u1", Symbol: "EVAL:B", TriggeredAt: base},
		{RuleID: "r1", UserID: "u1", Symbol: "EVAL:A", TriggeredAt: base},
		{RuleID: "r9", UserID: "u2", Symbol: "EVAL:A", TriggeredAt: base},
	} {
		clock.Store(base.Add(time.Duration(i) * time.Second).UnixNano())
		if err := s.Writer.SubmitWait(context.Background(), store.WriteOp{Alerts: []store.Alert{a}}); err != nil {
			t.Fatal(err)
		}
	}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	r := httpx.NewRouter(log)
	NewController(NewService(NewRepository(s)), log).Register(r)
	return r
}

func get(t *testing.T, r *gin.Engine, path string) (int, response) {
	t.Helper()
	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
	var out response
	if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil {
		t.Fatalf("%s: %v (%s)", path, err, w.Body.String())
	}
	if w.Code == 200 && out.Alerts == nil {
		t.Fatalf("%s: alerts must be [] not null: %s", path, w.Body.String())
	}
	return w.Code, out
}

func ids(resp response) string {
	var out []string
	for _, a := range resp.Alerts {
		out = append(out, a["alert_id"].(string))
	}
	return strings.Join(out, ",")
}

func TestListAlerts(t *testing.T) {
	r := setup(t)
	for _, tc := range []struct {
		query, want string
	}{
		{"", "a_1,a_2,a_3"},
		{"?since=2026-12-12T15:00:01Z", "a_2,a_3"},      // inclusive
		{"?since=2026-12-12T15:00:01.001Z", "a_3"},      // strictly after a_2
		{"?since=2026-12-12T16:00:01 01:00", "a_2,a_3"}, // '+' sent unescaped
		{"?since=1797087601", "a_2,a_3"},
		{"?since=1797087601000", "a_2,a_3"},
		{"?since=2026-12-12T15:00:03Z", ""},
		{"?rule_id=r1", "a_1,a_3"},
		{"?limit=2", "a_1,a_2"},
	} {
		code, resp := get(t, r, "/users/u1/alerts"+strings.ReplaceAll(tc.query, " ", "%20"))
		if code != 200 || ids(resp) != tc.want {
			t.Errorf("%q = %d [%s], want [%s]", tc.query, code, ids(resp), tc.want)
		}
	}
	if _, resp := get(t, r, "/users/nobody/alerts"); len(resp.Alerts) != 0 {
		t.Errorf("unknown user got %v", resp.Alerts)
	}
	if _, resp := get(t, r, "/users/u2/alerts"); ids(resp) != "a_4" {
		t.Errorf("u2 = %s", ids(resp))
	}
}

// Without limit the list is complete, however long: a cut-off list looks like lost alerts.
func TestListIsNeverCutOff(t *testing.T) {
	s, err := store.Open(context.Background(), filepath.Join(t.TempDir(), "alerts.db"), store.WriterOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	const n = 1_200
	op := store.WriteOp{Alerts: make([]store.Alert, n)}
	for i := range op.Alerts {
		op.Alerts[i] = store.Alert{RuleID: "r1", UserID: "u1", Symbol: "EVAL:A", TriggeredAt: base}
	}
	if err := s.Writer.SubmitWait(context.Background(), op); err != nil {
		t.Fatal(err)
	}
	r := httpx.NewRouter(slog.New(slog.DiscardHandler))
	NewController(NewService(NewRepository(s)), slog.New(slog.DiscardHandler)).Register(r)
	if _, resp := get(t, r, "/users/u1/alerts"); len(resp.Alerts) != n {
		t.Fatalf("got %d alerts, want %d", len(resp.Alerts), n)
	}
	if _, resp := get(t, r, "/users/u1/alerts?limit=20000"); len(resp.Alerts) != n {
		t.Fatalf("limit=20000 returned %d", len(resp.Alerts))
	}
}

func TestAlertShape(t *testing.T) {
	r := setup(t)
	_, resp := get(t, r, "/users/u1/alerts?limit=1")
	a := resp.Alerts[0]
	want := map[string]any{
		"alert_id": "a_1", "rule_id": "r1", "symbol": "EVAL:A",
		"triggered_at": "2026-12-12T15:00:00.480Z", "detected_at": "2026-12-12T15:00:00.000Z",
	}
	for k, v := range want {
		if a[k] != v {
			t.Errorf("%s = %v, want %v", k, a[k], v)
		}
	}
	if v, _ := json.Marshal(a["values"]); string(v) != `{"price":1.0852}` {
		t.Errorf("values = %s", v)
	}
	_, resp = get(t, r, "/users/u1/alerts?rule_id=r2")
	if v, _ := json.Marshal(resp.Alerts[0]["values"]); string(v) != `{}` {
		t.Errorf("empty values = %s, want {}", v)
	}
}

func TestBadQuery(t *testing.T) {
	r := setup(t)
	for _, q := range []string{"?since=yesterday", "?limit=0", "?limit=x", "?limit=-1"} {
		code, resp := get(t, r, "/users/u1/alerts"+q)
		if code != 400 || resp.Error == "" {
			t.Errorf("%s = %d %q", q, code, resp.Error)
		}
	}
}
