// Package indicator describes indicator operands and computes price-based
// indicators incrementally on candles built from ticks.
package indicator

import (
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"
)

// DailyInterval is the interval of daily rules.
const DailyInterval = "1day"

// StreamIntervals are the candle intervals the engine builds from ticks.
var StreamIntervals = map[string]time.Duration{
	"1min":  time.Minute,
	"5min":  5 * time.Minute,
	"15min": 15 * time.Minute,
	"30min": 30 * time.Minute,
	"1h":    time.Hour,
	"2h":    2 * time.Hour,
	"4h":    4 * time.Hour,
}

// StreamIntervalNames lists stream intervals in ascending order.
func StreamIntervalNames() string {
	type kv struct {
		k string
		d time.Duration
	}
	var all []kv
	for k, d := range StreamIntervals {
		all = append(all, kv{k, d})
	}
	sort.Slice(all, func(i, j int) bool { return all[i].d < all[j].d })
	names := make([]string, len(all))
	for i, x := range all {
		names[i] = x.k
	}
	return strings.Join(names, ", ")
}

// Spec identifies one indicator series: name, interval, API parameters and which output to read.
type Spec struct {
	Name     string            `json:"name"`
	Interval string            `json:"interval"`
	Params   map[string]string `json:"params,omitempty"` // passed to the API as query parameters
	Output   string            `json:"output,omitempty"` // e.g. macd_signal, lower_band; "" means the default output
}

// ParseSpec parses {"name": "rsi", "interval": "5min", "time_period": 14, "output": "..."}.
func ParseSpec(raw json.RawMessage) (Spec, error) {
	var obj map[string]any
	if err := json.Unmarshal(raw, &obj); err != nil || obj == nil {
		return Spec{}, fmt.Errorf(`"indicator" must be an object like {"name": "rsi", "interval": "5min", "time_period": 14}`)
	}
	s := Spec{Params: map[string]string{}}
	name, _ := obj["name"].(string)
	s.Name = strings.ToLower(strings.TrimSpace(name))
	if s.Name == "" {
		return Spec{}, fmt.Errorf(`indicator: "name" is required, e.g. "rsi", "sma", "ema", "macd", "bbands", "roc"`)
	}
	for _, r := range s.Name {
		if (r < 'a' || r > 'z') && (r < '0' || r > '9') && r != '_' {
			return Spec{}, fmt.Errorf("indicator: invalid name %q", name)
		}
	}
	iv, _ := obj["interval"].(string)
	s.Interval = strings.TrimSpace(iv)
	if s.Interval == "" {
		return Spec{}, fmt.Errorf(`indicator %s: "interval" is required, one of: %s, 1day`, s.Name, StreamIntervalNames())
	}
	if _, ok := StreamIntervals[s.Interval]; !ok && s.Interval != DailyInterval {
		return Spec{}, fmt.Errorf("indicator %s: unsupported interval %q, supported: %s, 1day", s.Name, s.Interval, StreamIntervalNames())
	}
	for k, v := range obj {
		switch k {
		case "name", "interval":
			continue
		case "output":
			out, ok := v.(string)
			if !ok {
				return Spec{}, fmt.Errorf(`indicator %s: "output" must be a string such as "macd_signal" or "lower_band"`, s.Name)
			}
			s.Output = out
			continue
		}
		switch x := v.(type) {
		case float64:
			s.Params[k] = strconv.FormatFloat(x, 'f', -1, 64)
		case string:
			s.Params[k] = x
		case bool:
			s.Params[k] = strconv.FormatBool(x)
		default:
			return Spec{}, fmt.Errorf("indicator %s: parameter %q must be a number, string or boolean", s.Name, k)
		}
	}
	return s, nil
}

// Key is a canonical identity of the series, including the output.
func (s Spec) Key() string {
	return s.SeriesKey() + "|" + s.Output
}

// SeriesKey identifies the computed series regardless of which output is read.
func (s Spec) SeriesKey() string {
	keys := make([]string, 0, len(s.Params))
	for k := range s.Params {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	b.WriteString(s.Name + "|" + s.Interval)
	for _, k := range keys {
		b.WriteString("|" + k + "=" + s.Params[k])
	}
	return b.String()
}

// Label is a short human name used in alert values, e.g. rsi(5min,time_period=14).
func (s Spec) Label() string {
	keys := make([]string, 0, len(s.Params))
	for k := range s.Params {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := []string{s.Interval}
	for _, k := range keys {
		parts = append(parts, k+"="+s.Params[k])
	}
	l := s.Name + "(" + strings.Join(parts, ",") + ")"
	if s.Output != "" {
		l += "." + s.Output
	}
	return l
}

// MarshalJSON writes the spec back in the rule format.
func (s Spec) MarshalJSON() ([]byte, error) {
	m := map[string]any{"name": s.Name, "interval": s.Interval}
	for k, v := range s.Params {
		if f, err := strconv.ParseFloat(v, 64); err == nil {
			m[k] = f
		} else {
			m[k] = v
		}
	}
	if s.Output != "" {
		m["output"] = s.Output
	}
	return json.Marshal(m)
}

func (s Spec) num(key string, def float64) (float64, error) {
	v, ok := s.Params[key]
	if !ok {
		return def, nil
	}
	f, err := strconv.ParseFloat(v, 64)
	if err != nil {
		return 0, fmt.Errorf("indicator %s: %s must be a number, got %q", s.Name, key, v)
	}
	return f, nil
}

func (s Spec) period(key string, def int) (int, error) {
	f, err := s.num(key, float64(def))
	if err != nil {
		return 0, err
	}
	if f < 1 || f > 1000 || f != float64(int(f)) {
		return 0, fmt.Errorf("indicator %s: %s must be a whole number from 1 to 1000, got %g", s.Name, key, f)
	}
	return int(f), nil
}
