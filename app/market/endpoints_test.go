package market

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"signalproof/app/indicator"
)

func TestIndicatorReadsEveryOutputOldestFirst(t *testing.T) {
	var got string
	c, _ := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		got = r.URL.Path + "?" + r.URL.Query().Get("fast_period") + "|" + r.URL.Query().Get("timezone") + "|" + r.URL.Query().Get("outputsize")
		_, _ = w.Write([]byte(`{"meta":{},"values":[
			{"datetime":"2026-12-11","macd":"1.5","macd_signal":"1.0","macd_hist":"0.5"},
			{"datetime":"2026-12-10","macd":"1.2","macd_signal":"bad","macd_hist":"0.1"},
			{"datetime":"not a date","macd":"9"}]}`))
	})
	spec := indicator.Spec{Name: "macd", Interval: "1day", Params: map[string]string{"fast_period": "8"}}
	pts, err := c.Indicator(context.Background(), "AAPL", spec, 300)
	if err != nil {
		t.Fatal(err)
	}
	if got != "/macd?8||300" {
		t.Errorf("request = %s, want the indicator's own endpoint with its parameters, no timezone for 1day", got)
	}
	if len(pts) != 2 || pts[0].Date != "2026-12-10" || pts[1].Values["macd_signal"] != 1 || pts[1].Values["macd_hist"] != 0.5 {
		t.Fatalf("points = %+v", pts)
	}
	if _, ok := pts[0].Values["macd_signal"]; ok {
		t.Error("a value that is not a number must be left out, not read as 0")
	}
}

func TestIntradayIndicatorsAskForUTC(t *testing.T) {
	var tz string
	c, _ := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		tz = r.URL.Query().Get("timezone")
		_, _ = w.Write([]byte(`{"values":[{"datetime":"2026-12-12 15:04:00","rsi":"55"}]}`))
	})
	pts, err := c.Indicator(context.Background(), "EUR/USD", indicator.Spec{Name: "rsi", Interval: "5min"}, 10)
	if err != nil || tz != "UTC" || !pts[0].Time.Equal(time.Date(2026, 12, 12, 15, 4, 0, 0, time.UTC)) {
		t.Fatalf("tz=%q pts=%+v err=%v", tz, pts, err)
	}
}

func TestNewsItems(t *testing.T) {
	c, _ := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/press_releases" || r.URL.Query().Get("outputsize") != "10" {
			t.Errorf("request %s", r.URL)
		}
		_, _ = w.Write([]byte(`{"press_releases":[
			{"id":"n2","datetime":"2026-12-12T14:00:00-05:00","title":"  Apple declares dividend ","source":"Business Wire"},
			{"id":"n1","datetime":"2026-12-11 09:30:00","title":"Older","source":"PR"},
			{"id":"","datetime":"2026-12-11 09:30:00","title":"no id: cannot be deduplicated"}]}`))
	})
	items, err := c.News(context.Background(), "AAPL", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(items) != 2 || items[0].Title != "Apple declares dividend" || items[0].Source != "Business Wire" {
		t.Fatalf("items = %+v", items)
	}
	if !items[0].Time.Equal(time.Date(2026, 12, 12, 19, 0, 0, 0, time.UTC)) || items[0].Time.Location() != time.UTC {
		t.Errorf("time = %s, want UTC", items[0].Time)
	}
	if !items[1].Time.Equal(time.Date(2026, 12, 11, 9, 30, 0, 0, time.UTC)) {
		t.Errorf("plain datetime = %s", items[1].Time)
	}
}

func TestEndpointReturnsTheDocumentAndAPIErrorsKeepTheirCode(t *testing.T) {
	c, _ := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/statistics" {
			_, _ = w.Write([]byte(`{"statistics":{"valuations_metrics":{"trailing_pe":"31.7"}}}`))
			return
		}
		_, _ = w.Write([]byte(`{"code":403,"message":"/balance_sheet is available exclusively with pro or higher plans","status":"error"}`))
	})
	doc, err := c.Endpoint(context.Background(), "statistics", "AAPL")
	if err != nil {
		t.Fatal(err)
	}
	if v, ok := Lookup(doc, strings.Split("statistics.valuations_metrics.trailing_pe", ".")); !ok || v != 31.7 {
		t.Errorf("lookup = %v %v", v, ok)
	}
	_, err = c.Endpoint(context.Background(), "balance_sheet", "AAPL")
	var ae *APIError
	if !errors.As(err, &ae) || ae.Code != 403 || !strings.Contains(err.Error(), "twelve data 403") {
		t.Errorf("err = %v, want an APIError with code 403", err)
	}
}

func TestNoKeyNoRequest(t *testing.T) {
	called := false
	c, _ := testClient(t, func(http.ResponseWriter, *http.Request) { called = true })
	c.key = ""
	if _, _, err := c.TimeSeries(context.Background(), "AAPL", "1day", 10); err == nil || !strings.Contains(err.Error(), "TWELVEDATA_API_KEY") || called {
		t.Errorf("err = %v called = %v", err, called)
	}
}

func TestLookupAndNumbers(t *testing.T) {
	doc := map[string]any{"a": []any{map[string]any{"b": "2.5", "c": 3.0, "d": "n/a", "e": nil}}}
	for _, c := range []struct {
		path string
		want float64
		ok   bool
	}{
		{"a.0.b", 2.5, true}, {"a.0.c", 3, true}, {"a.0.d", 0, false}, {"a.0.e", 0, false},
		{"a.-1.b", 0, false}, {"a.0", 0, false}, {"a.0.b.x", 0, false}, {"z", 0, false},
	} {
		if v, ok := Lookup(doc, strings.Split(c.path, ".")); v != c.want || ok != c.ok {
			t.Errorf("%s = %v %v, want %v %v", c.path, v, ok, c.want, c.ok)
		}
	}
	if c := NewClient("http://x/", "k", NewCreditLimiter(5), nil); c.Credits() == nil || c.base != "http://x" {
		t.Errorf("client = %+v", c)
	}
}
