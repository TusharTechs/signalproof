package cmd

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/spf13/cobra"
)

func init() {
	var o loadOpts
	c := &cobra.Command{
		Use:   "loadtest",
		Short: "Create many users and rules on EVAL: symbols, push ticks, and check every rule fired exactly once",
		RunE:  func(cmd *cobra.Command, _ []string) error { return loadtest(cmd.Context(), o) },
	}
	c.Flags().StringVar(&o.url, "url", "http://localhost:8080", "engine base URL")
	c.Flags().IntVar(&o.users, "users", 300, "users")
	c.Flags().IntVar(&o.rules, "rules", 10, "rules per user")
	c.Flags().IntVar(&o.symbols, "symbols", 500, "EVAL: symbols")
	c.Flags().IntVar(&o.steps, "steps", 40, "ticks per symbol")
	c.Flags().IntVar(&o.batch, "batch", 2000, "ticks per /eval/ticks request")
	c.Flags().IntVar(&o.workers, "workers", 8, "concurrent requests while creating rules")
	root.AddCommand(c)
}

type loadOpts struct {
	url                                          string
	users, rules, symbols, steps, batch, workers int
}

func loadtest(ctx context.Context, o loadOpts) error {
	if ctx == nil {
		ctx = context.Background()
	}
	run := fmt.Sprintf("lt%d", time.Now().Unix()%100000)
	client := &http.Client{Timeout: 2 * time.Minute}
	post := func(path string, body any) (int, []byte, error) {
		b, _ := json.Marshal(body)
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, o.url+path, bytes.NewReader(b))
		req.Header.Set("Content-Type", "application/json")
		resp, err := client.Do(req)
		if err != nil {
			return 0, nil, err
		}
		defer func() { _ = resp.Body.Close() }()
		var buf bytes.Buffer
		_, _ = buf.ReadFrom(resp.Body)
		return resp.StatusCode, buf.Bytes(), nil
	}
	sym := func(i int) string { return fmt.Sprintf("EVAL:%s-%d", run, i%o.symbols) }

	// Each rule crosses above a threshold between 100 and 109 exactly once on the price path below.
	total := o.users * o.rules
	fmt.Printf("creating %d rules for %d users on %d symbols...\n", total, o.users, o.symbols)
	start := time.Now()
	var failed atomic.Int64
	jobs := make(chan int)
	var wg sync.WaitGroup
	for range o.workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				u, k := i/o.rules, i
				rule := map[string]any{"name": fmt.Sprintf("load %d", k), "symbols": []string{sym(k)},
					"condition": map[string]any{"left": map[string]any{"price": map[string]any{}}, "op": "crosses_above", "right": map[string]any{"value": 100 + k%10}}}
				if st, _, err := post(fmt.Sprintf("/users/%s-u%d/rules", run, u), rule); err != nil || st != http.StatusCreated {
					failed.Add(1)
				}
			}
		}()
	}
	for i := range total {
		jobs <- i
	}
	close(jobs)
	wg.Wait()
	created := time.Since(start)
	if failed.Load() > 0 {
		return fmt.Errorf("%d rules failed to create", failed.Load())
	}
	fmt.Printf("  %d rules in %s (%.0f rules/s)\n", total, created.Round(time.Millisecond), float64(total)/created.Seconds())

	// Price path per symbol: from 95 up to 95+steps*0.5, interleaved across symbols in time order.
	t0 := time.Now().UTC().Add(-time.Hour)
	type tick struct {
		Symbol    string  `json:"symbol"`
		Price     float64 `json:"price"`
		Timestamp string  `json:"timestamp"`
	}
	var ticks []tick
	for s := 0; s < o.steps; s++ {
		for i := 0; i < o.symbols; i++ {
			ticks = append(ticks, tick{sym(i), 95 + float64(s)*0.5, t0.Add(time.Duration(s) * time.Second).Format(time.RFC3339Nano)})
		}
	}
	fmt.Printf("sending %d ticks in batches of %d...\n", len(ticks), o.batch)
	var lat []time.Duration
	start = time.Now()
	for i := 0; i < len(ticks); i += o.batch {
		end := min(i+o.batch, len(ticks))
		t := time.Now()
		st, body, err := post("/eval/ticks", map[string]any{"ticks": ticks[i:end]})
		if err != nil || st != http.StatusOK {
			return fmt.Errorf("eval ticks: %d %s %v", st, body, err)
		}
		lat = append(lat, time.Since(t))
	}
	elapsed := time.Since(start)
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	fmt.Printf("  %d ticks in %s: %.0f ticks/s, %d rule checks/s\n", len(ticks), elapsed.Round(time.Millisecond),
		float64(len(ticks))/elapsed.Seconds(), int(float64(len(ticks))*float64(total)/float64(o.symbols)/elapsed.Seconds()))
	fmt.Printf("  request latency (%d ticks, checked and committed): p50 %s, p99 %s, max %s\n", o.batch,
		lat[len(lat)/2].Round(time.Millisecond), lat[len(lat)*99/100].Round(time.Millisecond), lat[len(lat)-1].Round(time.Millisecond))

	// Exactly one alert per rule.
	got := 0
	dup := 0
	for u := range o.users {
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, fmt.Sprintf("%s/users/%s-u%d/alerts?limit=10000", o.url, run, u), nil)
		resp, err := client.Do(req)
		if err != nil {
			return err
		}
		var out struct {
			Alerts []struct {
				RuleID string `json:"rule_id"`
			} `json:"alerts"`
		}
		err = json.NewDecoder(resp.Body).Decode(&out)
		_ = resp.Body.Close()
		if err != nil {
			return err
		}
		seen := map[string]bool{}
		for _, a := range out.Alerts {
			if seen[a.RuleID] {
				dup++
			}
			seen[a.RuleID] = true
		}
		got += len(out.Alerts)
	}
	fmt.Printf("alerts: %d for %d rules, %d duplicates -> ", got, total, dup)
	if got != total || dup != 0 {
		fmt.Println("FAIL")
		return fmt.Errorf("expected exactly one alert per rule")
	}
	fmt.Println("OK, exactly one alert per rule")
	return nil
}
