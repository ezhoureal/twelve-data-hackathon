package alert

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"strconv"

	"github.com/gin-gonic/gin"

	"hackathon-backend/internal/httpx"
)

// Controller serves the alerts API.
type Controller struct {
	svc *Service
	log *slog.Logger
}

// NewController returns a Controller.
func NewController(svc *Service, log *slog.Logger) *Controller {
	return &Controller{svc: svc, log: log}
}

// Register mounts GET /users/:user_id/alerts.
func (ctl *Controller) Register(r gin.IRouter) {
	r.GET("/users/:user_id/alerts", ctl.list)
}

type alertDTO struct {
	AlertID     string          `json:"alert_id"`
	RuleID      string          `json:"rule_id"`
	Symbol      string          `json:"symbol"`
	TriggeredAt string          `json:"triggered_at"`
	DetectedAt  string          `json:"detected_at"`
	Values      json.RawMessage `json:"values"`
}

func (ctl *Controller) list(c *gin.Context) {
	q := Query{UserID: c.Param("user_id"), RuleID: c.Query("rule_id")}
	if s, ok := c.GetQuery("since"); ok && s != "" {
		t, err := httpx.ParseSince(s)
		if err != nil {
			httpx.Error(c, http.StatusBadRequest, err.Error())
			return
		}
		q.Since = t
	}
	if s := c.Query("limit"); s != "" {
		n, err := strconv.Atoi(s)
		if err != nil || n < 1 {
			httpx.Error(c, http.StatusBadRequest, "limit: "+strconv.Quote(s)+" is not a positive integer")
			return
		}
		q.Limit = n
	}
	alerts, err := ctl.svc.List(c.Request.Context(), q)
	if err != nil {
		ctl.log.Error("alert: list failed", "user_id", q.UserID, "err", err)
		httpx.Error(c, http.StatusInternalServerError, "internal error")
		return
	}
	out := make([]alertDTO, len(alerts))
	for i, a := range alerts {
		out[i] = alertDTO{
			AlertID: a.ID, RuleID: a.RuleID, Symbol: a.Symbol,
			TriggeredAt: httpx.FormatTime(a.TriggeredAt), DetectedAt: httpx.FormatTime(a.DetectedAt),
			Values: a.Values,
		}
	}
	c.JSON(http.StatusOK, gin.H{"alerts": out})
}
