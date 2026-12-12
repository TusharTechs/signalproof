// Package server assembles the HTTP API: middleware chain, domain controllers,
// health, status, OpenAPI and the trader UI.
package server

import (
	"context"
	"log/slog"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"

	"signalproof/app/daily"
	"signalproof/app/market"
	"signalproof/app/news"
	"signalproof/app/stream"
	"signalproof/web"
)

// Registrar is a domain controller.
type Registrar interface {
	Register(r gin.IRouter)
}

// StatusSource feeds GET /status.
type StatusSource struct {
	Engine  *stream.Engine
	Stream  *market.Stream
	Daily   *daily.Worker
	News    *news.Worker
	Credits *market.CreditLimiter
	Alerts  func(ctx context.Context) (int64, error)
	Started time.Time
}

// New builds the router with an explicit middleware chain.
func New(log *slog.Logger, status StatusSource, controllers ...Registrar) *gin.Engine {
	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	r.Use(gin.CustomRecoveryWithWriter(nil, func(c *gin.Context, err any) {
		log.Error("panic in handler", "err", err, "path", c.Request.URL.Path)
		c.AbortWithStatusJSON(http.StatusInternalServerError, gin.H{"error": "internal error"})
	}))
	r.Use(requestLog(log))
	r.Use(cors())
	r.HandleMethodNotAllowed = true
	r.NoRoute(func(c *gin.Context) {
		c.JSON(http.StatusNotFound, gin.H{"error": "no route " + c.Request.Method + " " + c.Request.URL.Path + "; see GET /openapi.json"})
	})
	r.NoMethod(func(c *gin.Context) {
		c.JSON(http.StatusMethodNotAllowed, gin.H{"error": "method " + c.Request.Method + " not allowed on " + c.Request.URL.Path + "; see GET /openapi.json"})
	})

	for _, ctl := range controllers {
		ctl.Register(r)
	}
	r.GET("/healthz", func(c *gin.Context) { c.JSON(http.StatusOK, gin.H{"status": "ok"}) })
	r.GET("/status", func(c *gin.Context) { c.JSON(http.StatusOK, status.Snapshot(c.Request.Context())) })
	r.GET("/openapi.json", func(c *gin.Context) { c.Data(http.StatusOK, "application/json", web.OpenAPI) })
	r.GET("/", func(c *gin.Context) { c.Data(http.StatusOK, "text/html; charset=utf-8", web.Index) })
	return r
}

// Snapshot is the live state of every part of the engine, served at /status.
func (s StatusSource) Snapshot(ctx context.Context) any {
	minute, total, limit := s.Credits.Stats()
	alerts, _ := s.Alerts(ctx)
	return gin.H{
		"uptime_s": int(time.Since(s.Started).Seconds()),
		"stream":   s.Stream.Status(),
		"engine":   s.Engine.Stats(),
		"daily":    s.Daily.Stats(),
		"news":     s.News.Stats(),
		"credits":  gin.H{"used_this_minute": minute, "limit_per_minute": limit, "used_total": total, "budgets": s.Credits.Budgets()},
		"alerts":   alerts,
		"quotes":   s.Engine.Quotes(),
	}
}

func requestLog(log *slog.Logger) gin.HandlerFunc {
	return func(c *gin.Context) {
		start := time.Now()
		c.Next()
		if c.Request.URL.Path == "/status" || c.Request.URL.Path == "/healthz" {
			return
		}
		lvl := slog.LevelInfo
		if c.Writer.Status() >= 500 {
			lvl = slog.LevelError
		}
		log.Log(c.Request.Context(), lvl, "http", "method", c.Request.Method, "path", c.Request.URL.Path,
			"status", c.Writer.Status(), "ms", time.Since(start).Milliseconds())
	}
}

// cors lets agents and browser tools on other origins call the API.
func cors() gin.HandlerFunc {
	return func(c *gin.Context) {
		h := c.Writer.Header()
		h.Set("Access-Control-Allow-Origin", "*")
		h.Set("Access-Control-Allow-Methods", "GET, POST, DELETE, OPTIONS")
		h.Set("Access-Control-Allow-Headers", "Content-Type, Authorization")
		if c.Request.Method == http.MethodOptions {
			c.AbortWithStatus(http.StatusNoContent)
		}
	}
}
