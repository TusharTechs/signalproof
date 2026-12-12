package rule

import (
	"errors"
	"log/slog"
	"net/http"

	"github.com/gin-gonic/gin"

	"signalproof/app/httpx"
)

// Controller exposes rules over HTTP.
type Controller struct {
	svc *Service
	log *slog.Logger
}

// NewController builds a controller.
func NewController(svc *Service, log *slog.Logger) *Controller {
	return &Controller{svc: svc, log: log}
}

// Register mounts the routes.
func (h *Controller) Register(r gin.IRouter) {
	r.POST("/users/:user_id/rules", h.create)
	r.GET("/users/:user_id/rules", h.list)
	r.GET("/users/:user_id/rules/:rule_id", h.get)
	r.DELETE("/users/:user_id/rules/:rule_id", h.delete)
}

func (h *Controller) create(c *gin.Context) {
	var req CreateRequest
	if err := httpx.DecodeJSON(c, &req); err != nil {
		httpx.Error(c, http.StatusBadRequest, err.Error())
		return
	}
	r, err := h.svc.Create(c.Request.Context(), c.Param("user_id"), req)
	if h.fail(c, err) {
		return
	}
	c.JSON(http.StatusCreated, gin.H{"rule_id": r.ID, "mode": r.Mode, "rule": r})
}

func (h *Controller) list(c *gin.Context) {
	rs, err := h.svc.List(c.Request.Context(), c.Param("user_id"))
	if h.fail(c, err) {
		return
	}
	if rs == nil {
		rs = []Rule{}
	}
	c.JSON(http.StatusOK, gin.H{"rules": rs})
}

func (h *Controller) get(c *gin.Context) {
	r, err := h.svc.Get(c.Request.Context(), c.Param("user_id"), c.Param("rule_id"))
	if h.fail(c, err) {
		return
	}
	c.JSON(http.StatusOK, r)
}

func (h *Controller) delete(c *gin.Context) {
	err := h.svc.Delete(c.Request.Context(), c.Param("user_id"), c.Param("rule_id"))
	if h.fail(c, err) {
		return
	}
	c.JSON(http.StatusOK, gin.H{"deleted": c.Param("rule_id")})
}

func (h *Controller) fail(c *gin.Context, err error) bool {
	if err == nil {
		return false
	}
	var ve *ValidationError
	switch {
	case errors.As(err, &ve):
		httpx.Error(c, http.StatusBadRequest, ve.Msg)
	case errors.Is(err, ErrNotFound):
		httpx.Error(c, http.StatusNotFound, "rule "+c.Param("rule_id")+" not found for user "+c.Param("user_id"))
	default:
		h.log.Error("rule request failed", "err", err)
		httpx.Error(c, http.StatusInternalServerError, "internal error")
	}
	return true
}
