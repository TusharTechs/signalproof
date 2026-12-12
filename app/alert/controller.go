package alert

import (
	"log/slog"
	"net/http"
	"strconv"

	"github.com/gin-gonic/gin"

	"signalproof/app/httpx"
)

// Controller exposes alert history.
type Controller struct {
	repo *Repository
	log  *slog.Logger
}

// NewController builds a controller.
func NewController(repo *Repository, log *slog.Logger) *Controller {
	return &Controller{repo: repo, log: log}
}

// Register mounts the routes.
func (h *Controller) Register(r gin.IRouter) {
	r.GET("/users/:user_id/alerts", h.list)
}

func (h *Controller) list(c *gin.Context) {
	since, err := ParseSince(c.Query("since"))
	if err != nil {
		httpx.Error(c, http.StatusBadRequest, err.Error())
		return
	}
	limit := 1000
	if l := c.Query("limit"); l != "" {
		n, err := strconv.Atoi(l)
		if err != nil || n < 1 || n > 10000 {
			httpx.Error(c, http.StatusBadRequest, "limit must be a whole number from 1 to 10000")
			return
		}
		limit = n
	}
	alerts, err := h.repo.List(c.Request.Context(), c.Param("user_id"), since, limit)
	if err != nil {
		h.log.Error("list alerts", "err", err)
		httpx.Error(c, http.StatusInternalServerError, "internal error")
		return
	}
	c.JSON(http.StatusOK, gin.H{"alerts": alerts})
}
