// Package market talks to Twelve Data: REST (daily candles, indicators,
// fundamentals) under a credit budget, and the real-time WebSocket.
package market

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"signalproof/app/indicator"
)

// Candle is one OHLC candle reduced to what rules use.
type Candle struct {
	Time  time.Time // candle open time
	Date  string    // YYYY-MM-DD for daily candles
	Close float64
}

// Point is one indicator row: date and its numeric outputs.
type Point struct {
	Date   string
	Time   time.Time
	Values map[string]float64
}

// APIError is an error answered by Twelve Data.
type APIError struct {
	Code    int
	Message string
}

func (e *APIError) Error() string { return fmt.Sprintf("twelve data %d: %s", e.Code, e.Message) }

// ErrNotFound reports a symbol or path with no data (e.g. earnings of an ETF).
var ErrNotFound = errors.New("no data")

// Client is a Twelve Data REST client. Every call costs one credit.
type Client struct {
	base    string
	key     string
	http    *http.Client
	credits *CreditLimiter
	log     *slog.Logger
}

// NewClient builds a client; base is normally https://api.twelvedata.com.
func NewClient(base, key string, credits *CreditLimiter, log *slog.Logger) *Client {
	return &Client{base: strings.TrimRight(base, "/"), key: key, http: &http.Client{Timeout: 20 * time.Second}, credits: credits, log: log}
}

// Credits exposes the limiter for status reporting.
func (c *Client) Credits() *CreditLimiter { return c.credits }

// Get calls an endpoint and decodes the JSON body into out. On 429 it waits for the
// next minute instead of retrying right away.
func (c *Client) Get(ctx context.Context, endpoint string, params url.Values, out any) error {
	if c.key == "" {
		return fmt.Errorf("TWELVEDATA_API_KEY is not set")
	}
	q := url.Values{}
	for k, v := range params {
		q[k] = v
	}
	q.Set("apikey", c.key)
	u := c.base + "/" + strings.TrimLeft(endpoint, "/") + "?" + q.Encode()
	for attempt := 0; ; attempt++ {
		if err := c.credits.Acquire(ctx); err != nil {
			return err
		}
		body, status, err := c.do(ctx, u)
		if err != nil {
			if attempt < 2 && ctx.Err() == nil {
				time.Sleep(time.Duration(attempt+1) * 500 * time.Millisecond)
				continue
			}
			return err
		}
		var head struct {
			Status  string `json:"status"`
			Code    int    `json:"code"`
			Message string `json:"message"`
		}
		_ = json.Unmarshal(body, &head)
		if status == http.StatusTooManyRequests || head.Code == http.StatusTooManyRequests {
			c.credits.Exhaust()
			c.log.Warn("credit limit reached, waiting for the next minute", "endpoint", endpoint)
			// The limiter now waits for the next minute. A 429 means "later", never
			// "failed": keep waiting until the caller's context gives up.
			continue
		}
		if head.Status == "error" || status >= 400 {
			code := head.Code
			if code == 0 {
				code = status
			}
			if code == 404 || code == 400 && strings.Contains(strings.ToLower(head.Message), "not found") {
				return fmt.Errorf("%s %s: %w: %s", endpoint, params.Get("symbol"), ErrNotFound, head.Message)
			}
			return &APIError{Code: code, Message: head.Message}
		}
		return json.Unmarshal(body, out)
	}
}

func (c *Client) do(ctx context.Context, u string) ([]byte, int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, 0, err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, 0, redact(err)
	}
	defer func() { _ = resp.Body.Close() }()
	b, err := io.ReadAll(io.LimitReader(resp.Body, 32<<20))
	return b, resp.StatusCode, err
}

// redact strips the query string (it holds the API key) from transport errors.
func redact(err error) error {
	var ue *url.Error
	if errors.As(err, &ue) {
		if i := strings.Index(ue.URL, "?"); i >= 0 {
			ue.URL = ue.URL[:i]
		}
		return ue
	}
	return err
}

type seriesResponse struct {
	Meta struct {
		Type             string `json:"type"`
		ExchangeTimezone string `json:"exchange_timezone"`
	} `json:"meta"`
	Values []map[string]any `json:"values"`
}

// TimeSeries returns candles oldest first. For intraday intervals times are UTC.
func (c *Client) TimeSeries(ctx context.Context, symbol, interval string, size int) ([]Candle, SeriesMeta, error) {
	p := url.Values{"symbol": {symbol}, "interval": {interval}, "outputsize": {strconv.Itoa(size)}}
	if interval != indicator.DailyInterval {
		p.Set("timezone", "UTC")
	}
	var r seriesResponse
	if err := c.Get(ctx, "time_series", p, &r); err != nil {
		return nil, SeriesMeta{}, err
	}
	out := make([]Candle, 0, len(r.Values))
	for _, v := range r.Values {
		dt, _ := v["datetime"].(string)
		t, err := parseTime(dt)
		if err != nil {
			continue
		}
		cl, ok := num(v["close"])
		if !ok {
			continue
		}
		out = append(out, Candle{Time: t, Date: t.Format(time.DateOnly), Close: cl})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Time.Before(out[j].Time) })
	return out, SeriesMeta{Type: r.Meta.Type, Timezone: r.Meta.ExchangeTimezone}, nil
}

// SeriesMeta tells what kind of instrument a series is, to decide which candle is still open.
type SeriesMeta struct {
	Type     string
	Timezone string
}

// IsAroundTheClock reports crypto and forex, which have a daily candle every calendar day.
func (m SeriesMeta) IsAroundTheClock() bool {
	t := strings.ToLower(m.Type)
	return strings.Contains(t, "currency") || strings.Contains(t, "crypto")
}

// Indicator returns an indicator series oldest first, with every numeric output per row.
func (c *Client) Indicator(ctx context.Context, symbol string, spec indicator.Spec, size int) ([]Point, error) {
	p := url.Values{"symbol": {symbol}, "interval": {spec.Interval}, "outputsize": {strconv.Itoa(size)}}
	for k, v := range spec.Params {
		p.Set(k, v)
	}
	if spec.Interval != indicator.DailyInterval {
		p.Set("timezone", "UTC")
	}
	var r seriesResponse
	if err := c.Get(ctx, spec.Name, p, &r); err != nil {
		return nil, err
	}
	out := make([]Point, 0, len(r.Values))
	for _, v := range r.Values {
		dt, _ := v["datetime"].(string)
		t, err := parseTime(dt)
		if err != nil {
			continue
		}
		pt := Point{Date: t.Format(time.DateOnly), Time: t, Values: map[string]float64{}}
		for k, raw := range v {
			if k == "datetime" {
				continue
			}
			if f, ok := num(raw); ok {
				pt.Values[k] = f
			}
		}
		out = append(out, pt)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Time.Before(out[j].Time) })
	return out, nil
}

// Endpoint returns the raw JSON of a per-symbol endpoint such as earnings or statistics.
func (c *Client) Endpoint(ctx context.Context, endpoint, symbol string) (any, error) {
	var out any
	if err := c.Get(ctx, endpoint, url.Values{"symbol": {symbol}}, &out); err != nil {
		return nil, err
	}
	return out, nil
}

// NewsItem is one press release or news headline mentioning a symbol.
type NewsItem struct {
	ID     string
	Time   time.Time
	Title  string
	Source string
}

// News returns the latest news items for a symbol, newest first.
func (c *Client) News(ctx context.Context, symbol string, size int) ([]NewsItem, error) {
	var out struct {
		Items []struct {
			ID       string `json:"id"`
			Datetime string `json:"datetime"`
			Title    string `json:"title"`
			Source   string `json:"source"`
		} `json:"press_releases"`
	}
	if err := c.Get(ctx, "press_releases", url.Values{"symbol": {symbol}, "outputsize": {strconv.Itoa(size)}}, &out); err != nil {
		return nil, err
	}
	items := make([]NewsItem, 0, len(out.Items))
	for _, it := range out.Items {
		if it.ID == "" {
			continue
		}
		t, err := time.Parse(time.RFC3339, it.Datetime)
		if err != nil {
			t, _ = parseTime(it.Datetime)
		}
		items = append(items, NewsItem{ID: it.ID, Time: t.UTC(), Title: strings.TrimSpace(it.Title), Source: it.Source})
	}
	return items, nil
}

func parseTime(s string) (time.Time, error) {
	for _, layout := range []string{time.DateTime, time.DateOnly} {
		if t, err := time.ParseInLocation(layout, s, time.UTC); err == nil {
			return t, nil
		}
	}
	return time.Time{}, fmt.Errorf("bad datetime %q", s)
}

func num(v any) (float64, bool) {
	switch x := v.(type) {
	case float64:
		return x, true
	case string:
		f, err := strconv.ParseFloat(x, 64)
		return f, err == nil
	case json.Number:
		f, err := x.Float64()
		return f, err == nil
	}
	return 0, false
}

// Lookup reads a dotted path in decoded JSON; numeric segments index arrays.
func Lookup(doc any, path []string) (float64, bool) {
	cur := doc
	for _, seg := range path {
		switch node := cur.(type) {
		case map[string]any:
			v, ok := node[seg]
			if !ok {
				return 0, false
			}
			cur = v
		case []any:
			i, err := strconv.Atoi(seg)
			if err != nil || i < 0 || i >= len(node) {
				return 0, false
			}
			cur = node[i]
		default:
			return 0, false
		}
	}
	return num(cur)
}
