package daily

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"sort"
	"strings"
	"testing"
	"time"

	"signalproof/app/indicator"
	"signalproof/app/market"
	"signalproof/app/rule"
)

// fixtureSource serves the organisers' public_candles.json as if it were the API.
type fixtureSource struct {
	Candles map[string][]struct {
		Date  string  `json:"date"`
		Close float64 `json:"close"`
		RSI   float64 `json:"rsi_14"`
		SMA   float64 `json:"sma_20"`
	} `json:"candles"`
	Earnings map[string]any `json:"earnings"`
}

func loadFixture(t *testing.T) *fixtureSource {
	t.Helper()
	b, err := os.ReadFile("testdata/public_candles.json")
	if err != nil {
		t.Fatal(err)
	}
	var f fixtureSource
	if err := json.Unmarshal(b, &f); err != nil {
		t.Fatal(err)
	}
	return &f
}

func (f *fixtureSource) TimeSeries(_ context.Context, symbol, _ string, _ int) ([]market.Candle, market.SeriesMeta, error) {
	rows, ok := f.Candles[symbol]
	if !ok {
		return nil, market.SeriesMeta{}, fmt.Errorf("%w: %s", market.ErrNotFound, symbol)
	}
	meta := market.SeriesMeta{Type: "Common Stock", Timezone: "America/New_York"}
	if symbol == "SPY" {
		meta.Type = "ETF"
	}
	if strings.Contains(symbol, "/") {
		meta = market.SeriesMeta{Type: "Digital Currency", Timezone: "UTC"}
	}
	out := make([]market.Candle, 0, len(rows))
	for _, r := range rows {
		d, _ := time.Parse(time.DateOnly, r.Date)
		out = append(out, market.Candle{Time: d, Date: r.Date, Close: r.Close})
	}
	return out, meta, nil
}

func (f *fixtureSource) Indicator(_ context.Context, symbol string, spec indicator.Spec, _ int) ([]market.Point, error) {
	var out []market.Point
	for _, r := range f.Candles[symbol] {
		v := map[string]float64{}
		switch {
		case spec.Name == "rsi" && spec.Params["time_period"] == "14":
			v["rsi"] = r.RSI
		case spec.Name == "sma" && spec.Params["time_period"] == "20":
			v["sma"] = r.SMA
		default:
			return nil, fmt.Errorf("fixture has no %s", spec.Label())
		}
		out = append(out, market.Point{Date: r.Date, Values: v})
	}
	return out, nil
}

func (f *fixtureSource) Endpoint(_ context.Context, endpoint, symbol string) (any, error) {
	if endpoint == "earnings" {
		if doc, ok := f.Earnings[symbol]; ok {
			return doc, nil
		}
		// The real API answers with earnings rows even for SPY; the type must decide.
		return map[string]any{"earnings": []any{map[string]any{"surprise_prc": 13.45}}}, nil
	}
	return nil, market.ErrNotFound
}

type publicCase struct {
	ID       string             `json:"id"`
	Rule     rule.CreateRequest `json:"rule"`
	Days     int                `json:"days"`
	Expected []struct {
		Symbol string `json:"symbol"`
		Date   string `json:"date"`
	} `json:"expected"`
}

// TestPublicDailyCases runs every public daily and fundamentals case offline.
func TestPublicDailyCases(t *testing.T) {
	b, err := os.ReadFile("testdata/public_cases.json")
	if err != nil {
		t.Fatal(err)
	}
	var cases struct {
		Daily        []publicCase `json:"daily"`
		Fundamentals []publicCase `json:"fundamentals"`
	}
	if err := json.Unmarshal(b, &cases); err != nil {
		t.Fatal(err)
	}
	data := NewData(loadFixture(t), slog.New(slog.NewTextHandler(io.Discard, nil)))
	data.now = func() time.Time { return time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC) }
	bt := NewBacktester(data, nil)

	for _, c := range append(cases.Daily, cases.Fundamentals...) {
		t.Run(c.ID, func(t *testing.T) {
			r, err := rule.Validate("u", c.Rule)
			if err != nil {
				t.Fatalf("validate: %v", err)
			}
			res, err := bt.Run(context.Background(), r, c.Days)
			if err != nil {
				t.Fatalf("backtest: %v", err)
			}
			var got, want []string
			for _, a := range res.Alerts {
				got = append(got, a.Symbol+" "+a.TriggeredAt)
			}
			for _, e := range c.Expected {
				want = append(want, e.Symbol+" "+e.Date)
			}
			sort.Strings(got)
			sort.Strings(want)
			if strings.Join(got, ",") != strings.Join(want, ",") {
				t.Errorf("got  %v\nwant %v", got, want)
			}
		})
	}
}

func TestSeriesKeptUntilNextClose(t *testing.T) {
	stock := market.SeriesMeta{Type: "Common Stock", Timezone: "America/New_York"}
	crypto := market.SeriesMeta{Type: "Digital Currency", Timezone: "UTC"}
	sat := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC) // Saturday
	if got := lastCloseDate(stock, sat); got != "2026-12-11" {
		t.Errorf("stock last close on Saturday = %s, want Friday 2026-12-11", got)
	}
	if got := nextClose(stock, sat).UTC(); !got.Equal(time.Date(2026, 12, 14, 21, 0, 0, 0, time.UTC)) {
		t.Errorf("stock next close = %s, want Monday 16:00 New York", got)
	}
	if got := lastCloseDate(crypto, sat); got != "2026-12-11" {
		t.Errorf("crypto last close = %s", got)
	}
	d := &Data{seriesTTL: 15 * time.Minute}
	fresh := dailySeries{candles: []market.Candle{{Date: "2026-12-11"}}, meta: crypto}
	if exp := d.seriesExpiry(fresh, sat); !exp.After(sat.Add(11 * time.Hour)) {
		t.Errorf("up-to-date crypto series expires at %s, want after the next UTC midnight", exp)
	}
	stale := dailySeries{candles: []market.Candle{{Date: "2026-12-10"}}, meta: crypto}
	if exp := d.seriesExpiry(stale, sat); exp != sat.Add(15*time.Minute) {
		t.Errorf("stale series expires at %s, want in 15 minutes", exp)
	}
}

func TestClosedOnlyDropsOpenCandle(t *testing.T) {
	cs := []market.Candle{{Date: "2026-12-11"}, {Date: "2026-12-12"}}
	crypto := market.SeriesMeta{Type: "Digital Currency", Timezone: "UTC"}
	stock := market.SeriesMeta{Type: "Common Stock", Timezone: "America/New_York"}
	noon := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	if got := closedOnly(cs, crypto, noon); len(got) != 1 {
		t.Errorf("crypto: today's candle must be dropped, got %d", len(got))
	}
	if got := closedOnly(cs, stock, noon); len(got) != 1 { // 07:00 in New York
		t.Errorf("stock before close: got %d", len(got))
	}
	evening := time.Date(2026, 12, 12, 22, 0, 0, 0, time.UTC) // 17:00 in New York
	if got := closedOnly(cs, stock, evening); len(got) != 2 {
		t.Errorf("stock after close: got %d", len(got))
	}
}
