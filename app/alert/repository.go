// Package alert serves GET /users/{user_id}/alerts. Alerts are written only through the store
// writer (store.WriteOp.Alerts) by the engine, the daily worker and the news worker.
package alert

import (
	"context"
	"database/sql"
	"encoding/json"
	"strconv"
	"time"

	"hackathon-backend/internal/store"
)

// Alert is one stored alert.
type Alert struct {
	ID          string
	RuleID      string
	Symbol      string
	TriggeredAt time.Time
	DetectedAt  time.Time
	Values      json.RawMessage
}

// Query selects a user's alerts with detected_at >= Since (zero = from the beginning), oldest first.
type Query struct {
	UserID string
	Since  time.Time
	RuleID string // optional filter
	Limit  int    // 0 = no limit
}

// Repository reads alerts from the read pool.
type Repository struct {
	read *sql.DB
}

// NewRepository returns a Repository over s.
func NewRepository(s *store.Store) *Repository {
	return &Repository{read: s.Read}
}

// Find returns the alerts matching q, ordered by (detected_at, alert_seq); never nil.
func (r *Repository) Find(ctx context.Context, q Query) ([]Alert, error) {
	query := `SELECT alert_seq, rule_id, symbol, triggered_at, detected_at, "values" FROM alerts
		WHERE user_id = ? AND detected_at >= ?`
	args := []any{q.UserID, store.ToNanos(q.Since)}
	if q.RuleID != "" {
		query += ` AND rule_id = ?`
		args = append(args, q.RuleID)
	}
	query += ` ORDER BY detected_at, alert_seq`
	if q.Limit > 0 {
		query += ` LIMIT ?`
		args = append(args, q.Limit)
	}

	rows, err := r.read.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Alert{}
	for rows.Next() {
		var a Alert
		var seq, trig, det int64
		var values string
		if err := rows.Scan(&seq, &a.RuleID, &a.Symbol, &trig, &det, &values); err != nil {
			return nil, err
		}
		a.ID = "a_" + strconv.FormatInt(seq, 10)
		a.TriggeredAt, a.DetectedAt = store.FromNanos(trig), store.FromNanos(det)
		a.Values = json.RawMessage(values)
		out = append(out, a)
	}
	return out, rows.Err()
}
