package stream

import (
	"time"

	"signalproof/app/indicator"
	"signalproof/app/market"
)

// maxBars bounds the closed-candle history kept per series (memory stays bounded).
const maxBars = 1000

// bar is a closed candle.
type bar struct {
	Start time.Time `json:"t"`
	Close float64   `json:"c"`
}

// series builds candles of one interval from ticks and feeds closed candles to indicators.
// A candle closes when the first tick of the next interval arrives.
type series struct {
	Interval string    `json:"interval"`
	Open     bool      `json:"open"`  // a candle is in progress
	Start    time.Time `json:"start"` // start of the candle in progress
	Close    float64   `json:"close"` // last price of the candle in progress
	Bars     []bar     `json:"bars"`  // closed candles, oldest first
	Warmed   bool      `json:"warmed"`

	dur   time.Duration
	inds  map[string]indicator.Indicator // by Spec.SeriesKey
	specs map[string]indicator.Spec      // by Spec.SeriesKey
	refs  map[string]int                 // rule references per SeriesKey
}

func newSeries(interval string) *series {
	s := &series{Interval: interval}
	s.init()
	return s
}

func (s *series) init() {
	s.dur = indicator.StreamIntervals[s.Interval]
	s.inds = map[string]indicator.Indicator{}
	s.specs = map[string]indicator.Spec{}
	s.refs = map[string]int{}
}

func (s *series) bucket(t time.Time) time.Time { return t.UTC().Truncate(s.dur) }

// tick applies one price. Ticks older than the candle in progress update its close only.
func (s *series) tick(t time.Time, price float64) {
	b := s.bucket(t)
	if s.Open && b.After(s.Start) {
		s.closeCandle()
	}
	if !s.Open || b.After(s.Start) {
		s.Open, s.Start = true, b
	}
	s.Close = price
}

func (s *series) closeCandle() {
	s.appendBar(bar{Start: s.Start, Close: s.Close})
	for _, ind := range s.inds {
		ind.Update(s.Close)
	}
}

func (s *series) appendBar(b bar) {
	s.Bars = append(s.Bars, b)
	if len(s.Bars) > maxBars {
		s.Bars = append(s.Bars[:0], s.Bars[len(s.Bars)-maxBars:]...)
	}
}

// addIndicator starts (or references) an indicator and replays history into it.
func (s *series) addIndicator(spec indicator.Spec) error {
	key := spec.SeriesKey()
	s.refs[key]++
	if _, ok := s.inds[key]; ok {
		return nil
	}
	ind, err := indicator.New(spec)
	if err != nil {
		s.refs[key]--
		return err
	}
	for _, b := range s.Bars {
		ind.Update(b.Close)
	}
	s.inds[key] = ind
	s.specs[key] = spec
	return nil
}

func (s *series) removeIndicator(spec indicator.Spec) {
	key := spec.SeriesKey()
	if s.refs[key]--; s.refs[key] <= 0 {
		delete(s.refs, key)
		delete(s.inds, key)
		delete(s.specs, key)
	}
}

// warm merges closed candles from /time_series that precede the local history,
// then rebuilds every indicator from the merged candles.
func (s *series) warm(candles []market.Candle) {
	limit := s.bucket(time.Now())
	if len(s.Bars) > 0 {
		limit = s.Bars[0].Start
	} else if s.Open {
		limit = s.Start
	}
	var merged []bar
	for _, c := range candles {
		if c.Time.Before(limit) {
			merged = append(merged, bar{Start: c.Time, Close: c.Close})
		}
	}
	merged = append(merged, s.Bars...)
	if len(merged) > maxBars {
		merged = merged[len(merged)-maxBars:]
	}
	s.Bars = merged
	s.Warmed = true
	for key, spec := range s.specs {
		if ind, err := indicator.New(spec); err == nil {
			for _, b := range s.Bars {
				ind.Update(b.Close)
			}
			s.inds[key] = ind
		}
	}
}
