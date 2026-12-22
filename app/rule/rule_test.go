package rule

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/gin-gonic/gin"

	"hackathon-backend/internal/httpx"
	"hackathon-backend/internal/store"
)

func init() { gin.SetMode(gin.TestMode) }

// fakeValidator rejects conditions containing "bad" and reports kind "stream".
type fakeValidator struct{}

func (fakeValidator) Validate(raw json.RawMessage, _ []string) (RuleMeta, error) {
	if strings.Contains(string(raw), "bad") {
		return RuleMeta{}, errors.New(`condition.op: unknown operator "bad"; use one of gt, lt`)
	}
	return RuleMeta{Kind: "stream"}, nil
}

// fakeEngine records calls, checks the ordering invariant against the DB, and can fail.
type fakeEngine struct {
	t        *testing.T
	repo     *Repository
	mu       sync.Mutex
	active   map[string]bool
	calls    []string
	addErr   error
	onRemove func(ruleID string)
}

func (e *fakeEngine) AddRule(ctx context.Context, r Rule) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.calls = append(e.calls, "add "+r.ID)
	if _, err := e.repo.Get(ctx, r.ID); err != nil {
		e.t.Errorf("AddRule before the row is committed: %v", err)
	}
	if e.addErr != nil {
		return e.addErr
	}
	e.active[r.ID] = true
	return nil
}

func (e *fakeEngine) RemoveRule(ctx context.Context, ruleID string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.calls = append(e.calls, "remove "+ruleID)
	if _, err := e.repo.Get(ctx, ruleID); err != nil {
		e.t.Errorf("RemoveRule after the row is deleted: %v", err)
	}
	if e.onRemove != nil {
		e.onRemove(ruleID)
	}
	delete(e.active, ruleID)
	return nil
}

type env struct {
	store  *store.Store
	repo   *Repository
	engine *fakeEngine
	router *gin.Engine
}

func newEnv(t *testing.T) *env {
	t.Helper()
	s, err := store.Open(context.Background(), filepath.Join(t.TempDir(), "rules.db"), store.WriterOptions{
		OnFatal: func(err error) { t.Errorf("OnFatal: %v", err) },
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	repo := NewRepository(s)
	eng := &fakeEngine{t: t, repo: repo, active: map[string]bool{}}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	r := httpx.NewRouter(log)
	NewController(NewService(repo, eng, fakeValidator{}), log).Register(r)
	return &env{store: s, repo: repo, engine: eng, router: r}
}

func (e *env) do(method, path, body string) (int, map[string]any) {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	w := httptest.NewRecorder()
	e.router.ServeHTTP(w, req)
	var out map[string]any
	_ = json.Unmarshal(w.Body.Bytes(), &out)
	return w.Code, out
}

const okBody = `{"name":"n","symbols":["EUR/USD"],"condition":{"left":{"price":{}},"op":"gt","right":{"value":1}}}`

func TestCreateListDelete(t *testing.T) {
	e := newEnv(t)
	code, body := e.do("POST", "/users/u1/rules", okBody)
	if code != 201 {
		t.Fatalf("create = %d %v", code, body)
	}
	id, _ := body["rule_id"].(string)
	if !strings.HasPrefix(id, "r_") || len(id) != 18 || body["kind"] != "stream" {
		t.Fatalf("body = %v", body)
	}
	if !e.engine.active[id] {
		t.Fatal("engine did not get the rule")
	}

	code, body = e.do("GET", "/users/u1/rules", "")
	rules, _ := body["rules"].([]any)
	if code != 200 || len(rules) != 1 {
		t.Fatalf("list = %d %v", code, body)
	}
	got := rules[0].(map[string]any)
	if got["rule_id"] != id || got["name"] != "n" {
		t.Fatalf("listed %v", got)
	}
	if cond, _ := json.Marshal(got["condition"]); string(cond) != `{"left":{"price":{}},"op":"gt","right":{"value":1}}` {
		t.Fatalf("condition = %s", cond)
	}

	code, body = e.do("GET", "/users/u2/rules", "")
	if rules, ok := body["rules"].([]any); code != 200 || !ok || len(rules) != 0 {
		t.Fatalf("other user = %d %v (want rules: [])", code, body)
	}
	if code, _ := e.do("DELETE", "/users/u2/rules/"+id, ""); code != 404 {
		t.Fatalf("delete by other user = %d", code)
	}

	code, body = e.do("DELETE", "/users/u1/rules/"+id, "")
	if code != 200 || body["rule_id"] != id || body["deleted"] != true {
		t.Fatalf("delete = %d %v", code, body)
	}
	if e.engine.active[id] {
		t.Fatal("engine still has the rule")
	}
	if code, body := e.do("DELETE", "/users/u1/rules/"+id, ""); code != 404 || body["error"] == "" {
		t.Fatalf("second delete = %d %v", code, body)
	}
	if _, body := e.do("GET", "/users/u1/rules", ""); len(body["rules"].([]any)) != 0 {
		t.Fatalf("rule still listed: %v", body)
	}
}

func TestCreateValidation(t *testing.T) {
	e := newEnv(t)
	for _, tc := range []struct {
		name, body, wantErr string
	}{
		{"empty symbols", `{"symbols":[],"condition":{"x":1}}`, "symbols: must contain at least one symbol"},
		{"missing symbols", `{"condition":{"x":1}}`, "symbols: must contain at least one symbol"},
		{"malformed", `{"name": `, "invalid JSON"},
		{"unknown field", `{"symbols":["A"],"conditon":{}}`, `unknown field "conditon"`},
		{"symbols not array", `{"symbols":"A","condition":{}}`, "symbols: must be an array of strings"},
		{"lowercase EVAL", `{"symbols":["eval:a"],"condition":{"x":1}}`, `symbols[0]: "eval:a": write the prefix in uppercase`},
		{"comma", `{"symbols":["AAPL,MSFT"],"condition":{"x":1}}`, `symbols[0]: "AAPL,MSFT" contains a comma`},
		{"blank symbol", `{"symbols":["A"," "],"condition":{"x":1}}`, "symbols[1]: empty"},
		{"bare EVAL", `{"symbols":["EVAL:"],"condition":{"x":1}}`, `symbols[0]: "EVAL:" needs a name`},
		{"missing condition", `{"symbols":["A"]}`, "condition: missing"},
		{"null condition", `{"symbols":["A"],"condition":null}`, "condition: missing"},
		{"validator", `{"symbols":["A"],"condition":{"op":"bad"}}`, `condition.op: unknown operator "bad"`},
		{"long name", `{"name":"` + strings.Repeat("x", 201) + `","symbols":["A"],"condition":{"x":1}}`, "name: longer than 200"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			code, body := e.do("POST", "/users/u1/rules", tc.body)
			msg, _ := body["error"].(string)
			if code != 400 || !strings.HasPrefix(msg, tc.wantErr) {
				t.Fatalf("= %d %q, want 400 %q", code, msg, tc.wantErr)
			}
		})
	}
	if len(e.engine.calls) != 0 {
		t.Fatalf("engine called on invalid input: %v", e.engine.calls)
	}
}

func TestCreateNormalizes(t *testing.T) {
	e := newEnv(t)
	code, body := e.do("POST", "/users/u1/rules", `{"symbols":[" EVAL:a ","EVAL:a","EVAL:A","AAPL","btc/usd","BTC/USD","SUPERf/USD","superf/usd"],"condition":{ "x" : 1 }}`)
	if code != 201 {
		t.Fatalf("= %d %v", code, body)
	}
	if body["name"] != "EVAL:a rule" {
		t.Errorf("default name = %v", body["name"])
	}
	if syms, _ := json.Marshal(body["symbols"]); string(syms) != `["EVAL:a","EVAL:A","AAPL","BTC/USD","SUPERf/USD"]` {
		t.Errorf("symbols = %s", syms)
	}
}

func TestEngineRejectionCompensates(t *testing.T) {
	for _, tc := range []struct {
		name   string
		err    error
		status int
	}{
		{"capacity", Reject("symbols: websocket limit of 1500 symbols reached; remove rules on other symbols first"), 400},
		{"internal", errors.New("loop stopped"), 500},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t)
			e.engine.addErr = tc.err
			code, body := e.do("POST", "/users/u1/rules", okBody)
			if code != tc.status {
				t.Fatalf("= %d %v", code, body)
			}
			if tc.status == 400 && body["error"] != tc.err.Error() {
				t.Fatalf("error = %v", body["error"])
			}
			if all, _ := e.repo.All(context.Background()); len(all) != 0 {
				t.Fatalf("row not compensated: %v", all)
			}
			if len(e.engine.calls) != 2 || !strings.HasPrefix(e.engine.calls[1], "remove ") {
				t.Fatalf("calls = %v", e.engine.calls)
			}
		})
	}
}

// An alert the engine queued before acknowledging RemoveRule commits before the delete: it is
// kept, and no rule_state row is resurrected.
func TestDeleteRacingAlert(t *testing.T) {
	e := newEnv(t)
	_, body := e.do("POST", "/users/u1/rules", okBody)
	id := body["rule_id"].(string)
	e.engine.onRemove = func(ruleID string) {
		err := e.store.Writer.Submit(context.Background(), store.WriteOp{
			Transitions: []store.StateTransition{{RuleID: ruleID, Symbol: "EUR/USD", WasTrue: true}},
			Alerts:      []store.Alert{{RuleID: ruleID, UserID: "u1", Symbol: "EUR/USD"}},
		})
		if err != nil {
			t.Error(err)
		}
	}
	if code, _ := e.do("DELETE", "/users/u1/rules/"+id, ""); code != 200 {
		t.Fatalf("delete = %d", code)
	}
	var alerts, states int
	_ = e.store.Read.QueryRow(`SELECT count(*) FROM alerts`).Scan(&alerts)
	_ = e.store.Read.QueryRow(`SELECT count(*) FROM rule_state`).Scan(&states)
	if alerts != 1 || states != 0 {
		t.Fatalf("alerts = %d, rule_state = %d; want 1, 0", alerts, states)
	}
}

func TestUserIDTooLong(t *testing.T) {
	e := newEnv(t)
	code, body := e.do(http.MethodGet, "/users/"+strings.Repeat("u", 129)+"/rules", "")
	if code != 400 || !strings.HasPrefix(body["error"].(string), "user_id:") {
		t.Fatalf("= %d %v", code, body)
	}
}
