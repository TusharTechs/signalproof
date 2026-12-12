package stream

import (
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	"signalproof/app/httpx"
	"signalproof/app/market"
)

// MaxEvalTicks bounds one eval request.
const MaxEvalTicks = 100_000

// Controller exposes POST /eval/ticks.
type Controller struct {
	engine *Engine
	token  string // optional: when set, requests need "Authorization: Bearer <token>"
	log    *slog.Logger
}

// NewController builds a controller. An empty token leaves the endpoint public.
func NewController(engine *Engine, token string, log *slog.Logger) *Controller {
	return &Controller{engine: engine, token: token, log: log}
}

// Register mounts the routes.
func (h *Controller) Register(r gin.IRouter) {
	r.POST("/eval/ticks", h.auth, h.ticks)
	r.GET("/history", h.history)
}

func (h *Controller) auth(c *gin.Context) {
	if h.token == "" {
		return
	}
	got, ok := strings.CutPrefix(c.GetHeader("Authorization"), "Bearer ")
	if !ok || subtle.ConstantTimeCompare([]byte(got), []byte(h.token)) != 1 {
		httpx.Error(c, http.StatusUnauthorized, `missing or wrong "Authorization: Bearer <token>" header`)
	}
}

type evalRequest struct {
	Ticks []evalTick `json:"ticks"`
}

type evalTick struct {
	Symbol    string          `json:"symbol"`
	Price     *float64        `json:"price"`
	Timestamp json.RawMessage `json:"timestamp"`
}

func (h *Controller) ticks(c *gin.Context) {
	var req evalRequest
	if err := httpx.DecodeJSON(c, &req); err != nil {
		httpx.Error(c, http.StatusBadRequest, err.Error())
		return
	}
	if req.Ticks == nil {
		httpx.Error(c, http.StatusBadRequest, `body must be {"ticks": [{"symbol": "EVAL:A", "price": 1.0849, "timestamp": "2026-12-12T15:00:00.120Z"}]}`)
		return
	}
	if len(req.Ticks) > MaxEvalTicks {
		httpx.Error(c, http.StatusBadRequest, fmt.Sprintf("too many ticks: %d, at most %d per request", len(req.Ticks), MaxEvalTicks))
		return
	}
	received := time.Now().UTC()
	ticks := make([]market.Tick, len(req.Ticks))
	for i, t := range req.Ticks {
		tick, err := t.parse()
		if err != nil {
			httpx.Error(c, http.StatusBadRequest, fmt.Sprintf("ticks[%d]: %v", i, err))
			return
		}
		tick.Received = received
		ticks[i] = tick
	}
	if err := h.engine.Eval(c.Request.Context(), ticks); err != nil {
		var te *TickError
		if errors.As(err, &te) {
			httpx.Error(c, http.StatusBadRequest, te.Msg)
			return
		}
		h.log.Error("eval ticks", "err", err)
		httpx.Error(c, http.StatusInternalServerError, "internal error")
		return
	}
	c.JSON(http.StatusOK, gin.H{"accepted": len(ticks)})
}

func (t evalTick) parse() (market.Tick, error) {
	sym := strings.TrimSpace(t.Symbol)
	if sym == "" {
		return market.Tick{}, errors.New(`"symbol" is required`)
	}
	if t.Price == nil || math.IsNaN(*t.Price) || math.IsInf(*t.Price, 0) {
		return market.Tick{}, fmt.Errorf("%s: \"price\" must be a finite number", sym)
	}
	ts, err := parseTimestamp(t.Timestamp)
	if err != nil {
		return market.Tick{}, fmt.Errorf("%s: %v", sym, err)
	}
	return market.Tick{Symbol: sym, Price: *t.Price, Time: ts}, nil
}

func parseTimestamp(raw json.RawMessage) (time.Time, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return time.Time{}, errors.New(`"timestamp" is required, RFC 3339 like 2026-12-12T15:00:00.120Z`)
	}
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		t, err := time.Parse(time.RFC3339Nano, s)
		if err != nil {
			return time.Time{}, fmt.Errorf("timestamp %q is not RFC 3339, e.g. 2026-12-12T15:00:00.120Z", s)
		}
		return t.UTC(), nil
	}
	var f float64
	if err := json.Unmarshal(raw, &f); err == nil {
		if f > 1e11 {
			return time.UnixMilli(int64(f)).UTC(), nil
		}
		return time.UnixMilli(int64(math.Round(f * 1000))).UTC(), nil
	}
	return time.Time{}, errors.New(`"timestamp" must be an RFC 3339 string or unix seconds/milliseconds`)
}

// history serves a symbol's recent prices for charts: GET /history?symbol=EUR/USD.
func (h *Controller) history(c *gin.Context) {
	sym := c.Query("symbol")
	if sym == "" {
		httpx.Error(c, http.StatusBadRequest, `symbol is required, e.g. /history?symbol=EUR/USD`)
		return
	}
	pts, ok := h.engine.History(sym)
	if !ok {
		httpx.Error(c, http.StatusNotFound, "no symbol "+sym+" is watched: create a rule on it first")
		return
	}
	c.JSON(http.StatusOK, gin.H{"symbol": sym, "points": pts})
}
