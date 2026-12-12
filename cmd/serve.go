package cmd

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/spf13/cobra"

	"signalproof/app/agent"
	"signalproof/app/alert"
	"signalproof/app/daily"
	"signalproof/app/journal"
	"signalproof/app/market"
	"signalproof/app/news"
	"signalproof/app/rule"
	"signalproof/app/server"
	"signalproof/app/store"
	"signalproof/app/stream"
)

// Credit caps per part of the engine, in percent of CREDITS_PER_MINUTE. They add up
// to more than 100 on purpose: a part can use credits the others leave idle, but no
// part can take more than its cap, so none of them can starve the rest.
const (
	budgetWarmups   = 50 // stream indicator warm-ups (/time_series, once per symbol and interval)
	budgetDaily     = 40 // live daily rules: series, indicators, fundamentals
	budgetNews      = 10 // /press_releases, one call per symbol per poll
	budgetBacktests = 30 // backtests requested through the API and the UI
)

func init() {
	root.AddCommand(&cobra.Command{
		Use:   "serve",
		Short: "Run the API, the WebSocket stream and the daily worker",
		RunE:  func(cmd *cobra.Command, _ []string) error { return serve(cmd.Context()) },
	})
}

func serve(parent context.Context) error {
	level := slog.LevelInfo
	if env("LOG_LEVEL", "info") == "debug" {
		level = slog.LevelDebug
	}
	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: level}))
	slog.SetDefault(log)
	if parent == nil {
		parent = context.Background()
	}
	ctx, stop := signal.NotifyContext(parent, os.Interrupt, syscall.SIGTERM)
	defer stop()

	credits, err := strconv.Atoi(env("CREDITS_PER_MINUTE", "610"))
	if err != nil || credits < 1 {
		return fmt.Errorf("CREDITS_PER_MINUTE must be a positive number")
	}
	key := os.Getenv("TWELVEDATA_API_KEY")

	db, err := store.Open(ctx, env("DB_PATH", "data/signalproof.db"))
	if err != nil {
		return err
	}
	defer func() { _ = db.Close() }()

	limiter := market.NewCreditLimiter(credits)
	// Per-minute caps inside the key's total: no single part of the engine can spend
	// it all, so a burst of backtests never starves live warm-ups and the other way round.
	warmups := limiter.Budget("stream_warmups", credits*budgetWarmups/100)
	dailyRules := limiter.Budget("daily_rules", credits*budgetDaily/100)
	newsPolls := limiter.Budget("news", credits*budgetNews/100)
	backtests := limiter.Budget("backtests", credits*budgetBacktests/100)
	client := market.NewClient(env("TWELVEDATA_REST_URL", "https://api.twelvedata.com"), key, limiter, log)

	var engine *stream.Engine
	ws := market.NewStream(env("TWELVEDATA_WS_URL", "wss://ws.twelvedata.com/v1/quotes/price"), key,
		func(t market.Tick) { engine.Live(t) }, log)
	jr := journal.New(db)
	engine = stream.New(stream.NewRepository(db, jr), client, ws, log)
	if err := engine.Start(market.WithBudget(ctx, warmups)); err != nil {
		return err
	}

	data := daily.NewData(client, log)
	worker := daily.NewWorker(data, jr, 5*time.Minute, log)

	rules := rule.NewService(rule.NewRepository(db))
	rules.Watch(engine)
	rules.Watch(worker)
	newsWorker := news.NewWorker(client, jr, time.Minute, log)
	rules.Watch(newsWorker)
	n, err := rules.Activate(ctx)
	if err != nil {
		return fmt.Errorf("load rules: %w", err)
	}
	log.Info("rules loaded", "count", n)
	go ws.Run(ctx)
	go worker.Run(market.WithBudget(ctx, dailyRules))
	go newsWorker.Run(market.WithBudget(ctx, newsPolls))

	alerts := alert.NewRepository(db)
	status := server.StatusSource{Engine: engine, Stream: ws, Daily: worker, News: newsWorker, Credits: limiter, Alerts: alerts.Count, Started: time.Now()}
	backtester := daily.NewBacktester(data, backtests)
	router := server.New(log, status,
		rule.NewController(rules, log),
		alert.NewController(alerts, log),
		daily.NewController(backtester, rules, log),
		agent.New(rules, alerts, backtester, status.Snapshot, log),
		stream.NewController(engine, os.Getenv("EVAL_TOKEN"), log),
	)

	srv := &http.Server{Addr: ":" + env("PORT", "8080"), Handler: router, ReadHeaderTimeout: 10 * time.Second}
	errc := make(chan error, 1)
	go func() {
		log.Info("listening", "addr", srv.Addr, "live_stream", key != "", "eval_auth", os.Getenv("EVAL_TOKEN") != "")
		errc <- srv.ListenAndServe()
	}()
	select {
	case err := <-errc:
		if !errors.Is(err, http.ErrServerClosed) {
			return err
		}
	case <-ctx.Done():
		shut, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = srv.Shutdown(shut)
	}
	log.Info("stopped")
	return nil
}
