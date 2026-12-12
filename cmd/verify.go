package cmd

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math"
	"os"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/spf13/cobra"

	"signalproof/app/indicator"
	"signalproof/app/market"
)

func init() {
	var symbols, intervals string
	c := &cobra.Command{
		Use:   "verify-indicators",
		Short: "Compare stream indicators computed from candles with the API's values (level 4: within 0.5%)",
		RunE: func(cmd *cobra.Command, _ []string) error {
			return verifyIndicators(cmd.Context(), strings.Split(symbols, ","), strings.Split(intervals, ","))
		},
	}
	c.Flags().StringVar(&symbols, "symbols", "BTC/USD,EUR/USD", "comma-separated symbols")
	c.Flags().StringVar(&intervals, "intervals", "1min,5min,1h", "comma-separated stream intervals")
	root.AddCommand(c)
}

var verifySpecs = []string{
	`{"name":"sma","time_period":20}`,
	`{"name":"ema","time_period":20}`,
	`{"name":"rsi","time_period":14}`,
	`{"name":"macd","output":"macd"}`,
	`{"name":"macd","output":"macd_signal"}`,
	`{"name":"bbands","output":"upper_band"}`,
	`{"name":"bbands","output":"lower_band"}`,
	`{"name":"roc","time_period":9}`,
}

func verifyIndicators(ctx context.Context, symbols, intervals []string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	client := market.NewClient(env("TWELVEDATA_REST_URL", "https://api.twelvedata.com"), os.Getenv("TWELVEDATA_API_KEY"), market.NewCreditLimiter(600), log)
	w := tabwriter.NewWriter(os.Stdout, 0, 2, 2, ' ', 0)
	_, _ = fmt.Fprintln(w, "SYMBOL\tINTERVAL\tINDICATOR\tCANDLE\tENGINE\tAPI\tDIFF\t")
	worst := 0.0
	for _, sym := range symbols {
		for _, iv := range intervals {
			candles, _, err := client.TimeSeries(ctx, sym, iv, 1000)
			if err != nil {
				return err
			}
			cut := time.Now().UTC().Truncate(indicator.StreamIntervals[iv])
			var closed []market.Candle
			for _, c := range candles {
				if c.Time.Before(cut) {
					closed = append(closed, c)
				}
			}
			if len(closed) == 0 {
				continue
			}
			last := closed[len(closed)-1]
			apiCache := map[string][]market.Point{}
			for _, js := range verifySpecs {
				var m map[string]any
				_ = json.Unmarshal([]byte(js), &m)
				m["interval"] = iv
				raw, _ := json.Marshal(m)
				spec, err := indicator.ParseSpec(raw)
				if err != nil {
					return err
				}
				ind, err := indicator.New(spec)
				if err != nil {
					return err
				}
				for _, c := range closed {
					ind.Update(c.Close)
				}
				mine, ok := ind.Value(spec.Output)
				if !ok {
					continue
				}
				pts, ok := apiCache[spec.SeriesKey()]
				if !ok {
					if pts, err = client.Indicator(ctx, sym, spec, 30); err != nil {
						return err
					}
					apiCache[spec.SeriesKey()] = pts
				}
				out := spec.Output
				if out == "" {
					out = spec.Name
				}
				for _, p := range pts {
					if !p.Time.Equal(last.Time) {
						continue
					}
					ref := p.Values[out]
					diff := math.Abs(mine-ref) / math.Max(math.Abs(ref), 1e-12) * 100
					worst = math.Max(worst, diff)
					_, _ = fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\t%s\t%.4f%%\t\n", sym, iv, spec.Label(), last.Time.Format("01-02 15:04"),
						strconv.FormatFloat(mine, 'g', 8, 64), strconv.FormatFloat(ref, 'g', 8, 64), diff)
				}
			}
		}
	}
	_ = w.Flush()
	fmt.Printf("\nworst difference: %.4f%% (level 4 allows 0.5%%; same 1000-candle warm-up as the engine)\n", worst)
	return nil
}
