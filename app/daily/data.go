// Package daily evaluates rules on closed daily candles and fundamentals:
// backtests over the last N trading days, and the daily worker for live alerts.
package daily

import (
	"context"
	"errors"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"time"

	"signalproof/app/indicator"
	"signalproof/app/market"
)

// historyBars covers 30-day windows plus context for crossings; it costs one credit either way.
const historyBars = 400

// Source is the REST data the daily engine needs.
type Source interface {
	TimeSeries(ctx context.Context, symbol, interval string, size int) ([]market.Candle, market.SeriesMeta, error)
	Indicator(ctx context.Context, symbol string, spec indicator.Spec, size int) ([]market.Point, error)
	Endpoint(ctx context.Context, endpoint, symbol string) (any, error)
}

type entry struct {
	mu      sync.Mutex
	fetched time.Time
	val     any
	err     error
}

// Data caches daily candles, indicator series and fundamentals so that many rules
// on one symbol cost one credit per series per refresh, not one per rule.
type Data struct {
	src       Source
	log       *slog.Logger
	now       func() time.Time
	seriesTTL time.Duration
	fieldTTL  time.Duration
	mu        sync.Mutex
	cache     map[string]*entry
}

// NewData builds the cache. Daily series refresh every 15 minutes (a new candle closes once a day),
// fundamentals every 6 hours (the task asks for no older than one day).
func NewData(src Source, log *slog.Logger) *Data {
	return &Data{src: src, log: log, now: time.Now, seriesTTL: 15 * time.Minute, fieldTTL: 6 * time.Hour, cache: map[string]*entry{}}
}

func (d *Data) get(ctx context.Context, key string, ttl time.Duration, fetch func(context.Context) (any, error)) (any, error) {
	d.mu.Lock()
	e, ok := d.cache[key]
	if !ok {
		e = &entry{}
		d.cache[key] = e
	}
	d.mu.Unlock()
	e.mu.Lock() // one fetch per key at a time: concurrent rules share it
	defer e.mu.Unlock()
	if !e.fetched.IsZero() && d.now().Sub(e.fetched) < ttl {
		return e.val, e.err
	}
	v, err := fetch(ctx)
	if err != nil && !errors.Is(err, market.ErrNotFound) {
		return nil, err // transient: do not cache
	}
	e.val, e.err, e.fetched = v, err, d.now()
	return v, err
}

// Candles returns closed daily candles, oldest first. The candle of the current
// trading day is still open and never counts.
func (d *Data) Candles(ctx context.Context, symbol string) ([]market.Candle, error) {
	s, err := d.series(ctx, symbol)
	return s.candles, err
}

type dailySeries struct {
	candles []market.Candle
	meta    market.SeriesMeta
}

func (d *Data) series(ctx context.Context, symbol string) (dailySeries, error) {
	v, err := d.get(ctx, "ts|"+symbol, d.seriesTTL, func(ctx context.Context) (any, error) {
		cs, meta, err := d.src.TimeSeries(ctx, symbol, indicator.DailyInterval, historyBars)
		if err != nil {
			return nil, err
		}
		return dailySeries{candles: closedOnly(cs, meta, d.now()), meta: meta}, nil
	})
	if err != nil {
		return dailySeries{}, err
	}
	return v.(dailySeries), nil
}

// companyEndpoints describe a company's reports: they do not exist for funds,
// ETFs, crypto or forex even when the API answers with data for them.
var companyEndpoints = map[string]bool{
	"earnings": true, "income_statement": true, "balance_sheet": true, "cash_flow": true, "earnings_estimate": true,
	"revenue_estimate": true, "eps_trend": true, "eps_revisions": true, "growth_estimates": true,
}

func isCompany(meta market.SeriesMeta) bool {
	t := strings.ToLower(meta.Type)
	return !meta.IsAroundTheClock() && !strings.Contains(t, "etf") && !strings.Contains(t, "fund") && !strings.Contains(t, "index")
}

// closedOnly drops today's candle while it is open. Crypto and forex have a candle for
// every UTC day; for exchanges, the candle of today closes at 16:00 exchange time.
func closedOnly(cs []market.Candle, meta market.SeriesMeta, now time.Time) []market.Candle {
	loc := time.UTC
	if meta.Timezone != "" && !meta.IsAroundTheClock() {
		if l, err := time.LoadLocation(meta.Timezone); err == nil {
			loc = l
		}
	}
	local := now.In(loc)
	today := local.Format(time.DateOnly)
	todayClosed := !meta.IsAroundTheClock() && local.Hour() >= 16
	out := cs[:0:0]
	for _, c := range cs {
		if c.Date > today || (c.Date == today && !todayClosed) {
			continue
		}
		out = append(out, c)
	}
	return out
}

// Indicator returns an indicator's daily values by date, for the spec's output.
func (d *Data) Indicator(ctx context.Context, symbol string, spec indicator.Spec) (map[string]float64, error) {
	v, err := d.get(ctx, "ind|"+symbol+"|"+spec.SeriesKey(), d.seriesTTL, func(ctx context.Context) (any, error) {
		return d.src.Indicator(ctx, symbol, spec, historyBars)
	})
	if err != nil {
		return nil, err
	}
	points, _ := v.([]market.Point)
	out := make(map[string]float64, len(points))
	for _, p := range points {
		if f, ok := pickOutput(p.Values, spec); ok {
			out[p.Date] = f
		}
	}
	return out, nil
}

// pickOutput selects the requested output, else the one named like the indicator,
// else the first output (upper_band for bbands, as on the stream).
func pickOutput(vals map[string]float64, spec indicator.Spec) (float64, bool) {
	if spec.Output != "" {
		f, ok := vals[spec.Output]
		return f, ok
	}
	if f, ok := vals[spec.Name]; ok {
		return f, true
	}
	if f, ok := vals["upper_band"]; ok {
		return f, true
	}
	keys := make([]string, 0, len(vals))
	for k := range vals {
		keys = append(keys, k)
	}
	if len(keys) == 0 {
		return 0, false
	}
	sort.Strings(keys)
	return vals[keys[0]], true
}

// Field reads a fundamentals path like earnings.earnings.0.surprise_prc.
// A path that does not exist for the symbol is unknown (every comparison with it is false).
func (d *Data) Field(ctx context.Context, symbol, path string) (float64, bool, error) {
	parts := strings.Split(path, ".")
	endpoint := parts[0]
	if companyEndpoints[endpoint] {
		s, err := d.series(ctx, symbol) // cached: the type comes with the candles
		if err != nil {
			return 0, false, err
		}
		if !isCompany(s.meta) {
			return 0, false, nil
		}
	}
	v, err := d.get(ctx, "field|"+symbol+"|"+endpoint, d.fieldTTL, func(ctx context.Context) (any, error) {
		doc, err := d.src.Endpoint(ctx, endpoint, symbol)
		var ae *market.APIError
		if errors.As(err, &ae) && ae.Code != 429 && ae.Code < 500 {
			// e.g. an endpoint not available for this instrument or plan: no value.
			d.log.Info("fundamentals unavailable", "symbol", symbol, "endpoint", endpoint, "err", err)
			return nil, market.ErrNotFound
		}
		return doc, err
	})
	if errors.Is(err, market.ErrNotFound) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	f, ok := market.Lookup(v, parts[1:])
	return f, ok, nil
}
