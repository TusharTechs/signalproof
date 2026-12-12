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

	"signalproof/app/alert"
	"signalproof/app/daily"
	"signalproof/app/market"
	"signalproof/app/rule"
	"signalproof/app/server"
	"signalproof/app/store"
	"signalproof/app/stream"
)

func init() {
	root.AddCommand(&cobra.Command{
		Use:   "serve",
		Short: "Run the API, the WebSocket stream and the daily worker",
		RunE:  func(cmd *cobra.Command, _ []string) error { return serve(cmd.Context()) },
	})
}

func serve(parent context.Context) error {
	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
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
	defer db.Close()

	limiter := market.NewCreditLimiter(credits)
	client := market.NewClient(env("TWELVEDATA_REST_URL", "https://api.twelvedata.com"), key, limiter, log)

	var engine *stream.Engine
	ws := market.NewStream(env("TWELVEDATA_WS_URL", "wss://ws.twelvedata.com/v1/quotes/price"), key,
		func(t market.Tick) { engine.Live(t) }, log)
	engine = stream.New(stream.NewRepository(db), client, ws, log)
	if err := engine.Start(ctx); err != nil {
		return err
	}

	rules := rule.NewService(rule.NewRepository(db))
	rules.Watch(engine)
	stored, err := rules.All(ctx)
	if err != nil {
		return fmt.Errorf("load rules: %w", err)
	}
	for _, r := range stored {
		engine.RuleAdded(r)
	}
	log.Info("rules loaded", "count", len(stored))
	go ws.Run(ctx)

	data := daily.NewData(client, log)
	alerts := alert.NewRepository(db)
	router := server.New(log,
		server.StatusSource{Engine: engine, Stream: ws, Credits: limiter, Alerts: alerts.Count, Started: time.Now()},
		rule.NewController(rules, log),
		alert.NewController(alerts, log),
		daily.NewController(daily.NewBacktester(data), rules, log),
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
