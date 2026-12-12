package market

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func testClient(t *testing.T, h http.HandlerFunc) (*Client, *CreditLimiter) {
	t.Helper()
	ts := httptest.NewServer(h)
	t.Cleanup(ts.Close)
	lim := NewCreditLimiter(100)
	lim.window = 50 * time.Millisecond
	return NewClient(ts.URL, "secret-key", lim, slog.New(slog.NewTextHandler(io.Discard, nil))), lim
}

func TestClientErrors(t *testing.T) {
	c, _ := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Query().Get("symbol") {
		case "NOPE":
			_, _ = io.WriteString(w, `{"code":404,"message":"**symbol** not found: NOPE","status":"error"}`)
		case "BAD":
			_, _ = io.WriteString(w, `{"code":400,"message":"**interval** is not supported","status":"error"}`)
		default:
			_, _ = io.WriteString(w, `{"status":"ok"}`)
		}
	})
	ctx := context.Background()
	if _, err := c.Endpoint(ctx, "statistics", "NOPE"); !errors.Is(err, ErrNotFound) {
		t.Errorf("unknown symbol: %v, want ErrNotFound (a missing path compares false)", err)
	}
	var apiErr *APIError
	if _, err := c.Endpoint(ctx, "statistics", "BAD"); !errors.As(err, &apiErr) || apiErr.Code != 400 {
		t.Errorf("bad request: %v, want an APIError 400 passed on to the user", err)
	}
}

func TestClientWaitsOutA429(t *testing.T) {
	var calls atomic.Int64
	c, lim := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = io.WriteString(w, `{"code":429,"message":"out of credits","status":"error"}`)
			return
		}
		_, _ = io.WriteString(w, `{"status":"ok"}`)
	})
	if _, err := c.Endpoint(context.Background(), "statistics", "AAPL"); err != nil {
		t.Fatalf("a 429 must delay the call, not fail it: %v", err)
	}
	if calls.Load() != 2 {
		t.Errorf("calls = %d, want one retry after the 429", calls.Load())
	}
	if _, total, _ := lim.Stats(); total != 2 {
		t.Errorf("credits counted = %d, want 2", total)
	}
}

func TestClientNeverLeaksTheKey(t *testing.T) {
	lim := NewCreditLimiter(100)
	c := NewClient("http://127.0.0.1:1", "secret-key", lim, slog.New(slog.NewTextHandler(io.Discard, nil)))
	_, err := c.Endpoint(context.Background(), "statistics", "AAPL")
	if err == nil || strings.Contains(err.Error(), "secret-key") {
		t.Fatalf("transport error %v must not contain the API key", err)
	}
}

func TestTimeSeriesIsOldestFirstInUTC(t *testing.T) {
	c, _ := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("timezone") != "UTC" {
			t.Errorf("intraday series must be requested in UTC, got %q", r.URL.RawQuery)
		}
		_, _ = io.WriteString(w, `{"meta":{"type":"Physical Currency"},"values":[
			{"datetime":"2026-12-12 15:01:00","close":"1.0852"},
			{"datetime":"2026-12-12 15:00:00","close":"1.0849"}],"status":"ok"}`)
	})
	cs, meta, err := c.TimeSeries(context.Background(), "EUR/USD", "1min", 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(cs) != 2 || cs[0].Close != 1.0849 || !cs[0].Time.Equal(time.Date(2026, 12, 12, 15, 0, 0, 0, time.UTC)) {
		t.Errorf("candles = %+v, want oldest first", cs)
	}
	if !meta.IsAroundTheClock() {
		t.Errorf("forex must count as trading around the clock")
	}
}
