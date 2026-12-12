package daily

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	"signalproof/app/httpx"
	"signalproof/app/market"
	"signalproof/app/rule"
)

// RuleGetter loads a stored rule.
type RuleGetter interface {
	Get(ctx context.Context, userID, ruleID string) (rule.Rule, error)
}

// Controller exposes backtests.
type Controller struct {
	bt    *Backtester
	rules RuleGetter
	log   *slog.Logger
}

// NewController builds a controller.
func NewController(bt *Backtester, rules RuleGetter, log *slog.Logger) *Controller {
	return &Controller{bt: bt, rules: rules, log: log}
}

// Register mounts the routes.
func (h *Controller) Register(r gin.IRouter) {
	r.GET("/users/:user_id/rules/:rule_id/backtest", h.stored)
	r.POST("/users/:user_id/backtest", h.preview)
}

func (h *Controller) days(c *gin.Context) (int, bool) {
	d := 30
	if s := c.Query("days"); s != "" {
		n, err := strconv.Atoi(s)
		if err != nil || n < 1 || n > MaxDays {
			httpx.Error(c, http.StatusBadRequest, "days must be a whole number from 1 to 365")
			return 0, false
		}
		d = n
	}
	return d, true
}

func (h *Controller) stored(c *gin.Context) {
	days, ok := h.days(c)
	if !ok {
		return
	}
	r, err := h.rules.Get(c.Request.Context(), c.Param("user_id"), c.Param("rule_id"))
	if errors.Is(err, rule.ErrNotFound) {
		httpx.Error(c, http.StatusNotFound, "rule "+c.Param("rule_id")+" not found for user "+c.Param("user_id"))
		return
	}
	if err != nil {
		h.log.Error("load rule", "err", err)
		httpx.Error(c, http.StatusInternalServerError, "internal error")
		return
	}
	h.run(c, r, days)
}

// preview backtests a rule body without storing it: try a rule before saving it.
func (h *Controller) preview(c *gin.Context) {
	days, ok := h.days(c)
	if !ok {
		return
	}
	var req rule.CreateRequest
	if err := httpx.DecodeJSON(c, &req); err != nil {
		httpx.Error(c, http.StatusBadRequest, err.Error())
		return
	}
	r, err := rule.Validate(c.Param("user_id"), req)
	if err != nil {
		httpx.Error(c, http.StatusBadRequest, err.Error())
		return
	}
	h.run(c, r, days)
}

func (h *Controller) run(c *gin.Context, r rule.Rule, days int) {
	ctx, cancel := context.WithTimeout(c.Request.Context(), 110*time.Second)
	defer cancel()
	res, err := h.bt.Run(ctx, r, days)
	var ue *UnsupportedError
	var ae *market.APIError
	switch {
	case err == nil:
		c.JSON(http.StatusOK, res)
	case errors.As(err, &ue):
		httpx.Error(c, http.StatusBadRequest, ue.Msg)
	case errors.As(err, &ae) && ae.Code == 400:
		httpx.Error(c, http.StatusBadRequest, "market data: "+err.Error())
	case errors.Is(err, market.ErrNotFound):
		httpx.Error(c, http.StatusBadRequest, "no daily data for "+strings.ReplaceAll(err.Error(), "**", "")+": check the symbol, e.g. AAPL, EUR/USD, BTC/USD")
	default:
		h.log.Error("backtest failed", "rule", r.ID, "err", err)
		httpx.Error(c, http.StatusBadGateway, "market data unavailable: "+err.Error())
	}
}
