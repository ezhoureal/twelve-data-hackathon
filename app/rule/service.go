package rule

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base32"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"
)

// Limits on a create request.
const (
	MaxUserIDLen  = 128
	MaxNameLen    = 200
	MaxSymbols    = 5000
	MaxSymbolLen  = 64
	evalPrefix    = "EVAL:"
	defaultSuffix = " rule"
)

// Service orchestrates rule CRUD. Ordering invariant: the rule row exists on disk for a superset
// of the time the engine has the rule (create = DB then engine, delete = engine then DB).
type Service struct {
	repo      *Repository
	engine    Engine
	validator Validator
	now       func() time.Time
}

// NewService returns a Service.
func NewService(repo *Repository, engine Engine, validator Validator) *Service {
	return &Service{repo: repo, engine: engine, validator: validator, now: time.Now}
}

// Create validates, persists and activates a rule. Client errors are *InvalidError.
func (s *Service) Create(ctx context.Context, userID string, req CreateRequest) (Rule, error) {
	if err := checkUserID(userID); err != nil {
		return Rule{}, err
	}
	symbols, err := normalizeSymbols(req.Symbols)
	if err != nil {
		return Rule{}, err
	}
	name := strings.TrimSpace(req.Name)
	if utf8.RuneCountInString(name) > MaxNameLen {
		return Rule{}, invalid("name: longer than %d characters; shorten it", MaxNameLen)
	}
	if name == "" {
		name = symbols[0] + defaultSuffix
	}
	cond := bytes.TrimSpace(req.Condition)
	if len(cond) == 0 || bytes.Equal(cond, []byte("null")) {
		return Rule{}, invalid(`condition: missing; send {"all": [...]}, {"any": [...]}, {"news": {}} or {"left": ..., "op": ..., "right": ...}`)
	}
	var compact bytes.Buffer
	if err := json.Compact(&compact, cond); err != nil {
		return Rule{}, invalid("condition: invalid JSON: %v", err)
	}
	meta, err := s.validator.Validate(compact.Bytes(), symbols)
	if err != nil {
		return Rule{}, &InvalidError{Msg: err.Error()}
	}

	r := Rule{
		ID:        newID(),
		UserID:    userID,
		Name:      name,
		Kind:      meta.Kind,
		Symbols:   symbols,
		Condition: compact.Bytes(),
		CreatedAt: s.now().UTC(),
	}
	if err := s.repo.Insert(ctx, r); err != nil {
		return Rule{}, fmt.Errorf("persist rule: %w", err)
	}
	if err := s.engine.AddRule(ctx, r); err != nil {
		// Compensate even if the client went away: the engine must not keep a rule without a row,
		// and the row must not outlive a rejected rule.
		bg := context.WithoutCancel(ctx)
		if rmErr := s.engine.RemoveRule(bg, r.ID); rmErr != nil {
			return Rule{}, fmt.Errorf("activate rule: %w (and remove: %v)", err, rmErr)
		}
		if delErr := s.repo.Delete(bg, r.ID); delErr != nil {
			return Rule{}, fmt.Errorf("activate rule: %w (and delete: %v)", err, delErr)
		}
		if rej, ok := errors.AsType[*RejectedError](err); ok {
			return Rule{}, &InvalidError{Msg: rej.Reason}
		}
		return Rule{}, fmt.Errorf("activate rule: %w", err)
	}
	return r, nil
}

// List returns a user's rules, oldest first.
func (s *Service) List(ctx context.Context, userID string) ([]Rule, error) {
	if err := checkUserID(userID); err != nil {
		return nil, err
	}
	return s.repo.ListByUser(ctx, userID)
}

// Delete deactivates and deletes a rule. ErrNotFound if it does not exist or belongs to another user.
func (s *Service) Delete(ctx context.Context, userID, ruleID string) error {
	r, err := s.repo.Get(ctx, ruleID)
	if err != nil {
		return err
	}
	if r.UserID != userID {
		return ErrNotFound
	}
	if err := s.engine.RemoveRule(ctx, ruleID); err != nil {
		return fmt.Errorf("deactivate rule: %w", err)
	}
	if err := s.repo.Delete(context.WithoutCancel(ctx), ruleID); err != nil {
		return fmt.Errorf("delete rule: %w", err)
	}
	return nil
}

func invalid(format string, args ...any) error {
	return &InvalidError{Msg: fmt.Sprintf(format, args...)}
}

func checkUserID(userID string) error {
	if userID == "" || len(userID) > MaxUserIDLen {
		return invalid("user_id: must be 1 to %d bytes", MaxUserIDLen)
	}
	return nil
}

// normalizeSymbols trims, checks and de-duplicates symbols, preserving order. Twelve Data ignores
// case, so an all-lowercase symbol is uppercased; a mixed-case one is kept, because some real
// symbols are (SUPERf/USD). EVAL: names are case-sensitive.
func normalizeSymbols(in []string) ([]string, error) {
	if len(in) == 0 {
		return nil, invalid(`symbols: must contain at least one symbol, e.g. ["EUR/USD"]`)
	}
	if len(in) > MaxSymbols {
		return nil, invalid("symbols: %d symbols, at most %d allowed; split the rule", len(in), MaxSymbols)
	}
	out := make([]string, 0, len(in))
	seen := make(map[string]bool, len(in))
	for i, raw := range in {
		s := strings.TrimSpace(raw)
		switch {
		case s == "":
			return nil, invalid(`symbols[%d]: empty; use a symbol like "EUR/USD"`, i)
		case len(s) > MaxSymbolLen:
			return nil, invalid("symbols[%d]: longer than %d characters", i, MaxSymbolLen)
		case strings.ContainsAny(s, " \t\r\n"):
			return nil, invalid("symbols[%d]: %q contains whitespace", i, s)
		case s == evalPrefix:
			return nil, invalid(`symbols[%d]: "EVAL:" needs a name, e.g. "EVAL:A"`, i)
		case !strings.HasPrefix(s, evalPrefix) && strings.HasPrefix(strings.ToUpper(s), evalPrefix):
			return nil, invalid(`symbols[%d]: %q: write the prefix in uppercase, "EVAL:"`, i, s)
		case strings.Contains(s, ","):
			return nil, invalid(`symbols[%d]: %q contains a comma; give each symbol its own array element`, i, s)
		}
		key := s
		if !strings.HasPrefix(s, evalPrefix) {
			key = strings.ToUpper(s)
			if strings.ToLower(s) == s {
				s = key
			}
		}
		if !seen[key] {
			seen[key] = true
			out = append(out, s)
		}
	}
	return out, nil
}

var idEncoding = base32.NewEncoding("abcdefghijklmnopqrstuvwxyz234567").WithPadding(base32.NoPadding)

// newID returns "r_" + 16 base32 chars (80 random bits).
func newID() string {
	b := make([]byte, 10)
	_, _ = rand.Read(b) // never fails (crypto/rand docs)
	return "r_" + idEncoding.EncodeToString(b)
}
