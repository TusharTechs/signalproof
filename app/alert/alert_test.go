package alert

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestIDIsDeterministicPerFiring(t *testing.T) {
	first, replay := ID("r1", "EVAL:A", 1), ID("r1", "EVAL:A", 1)
	if first != replay || !strings.HasPrefix(first, "a_") {
		t.Fatalf("ids %q and %q: the same firing must get the same id", first, replay)
	}
	ids := map[string]bool{}
	for _, id := range []string{ID("r1", "EVAL:A", 1), ID("r1", "EVAL:A", 2), ID("r1", "EVAL:B", 1), ID("r2", "EVAL:A", 1)} {
		ids[id] = true
	}
	if len(ids) != 4 {
		t.Fatal("different firings must get different ids")
	}
}

func TestMarshalUsesUTCMilliseconds(t *testing.T) {
	dubai := time.FixedZone("GST", 4*3600)
	a := Alert{AlertID: "a", RuleID: "r", Symbol: "EVAL:A",
		TriggeredAt: time.Date(2026, 12, 12, 19, 0, 0, 480_000_000, dubai),
		DetectedAt:  time.Date(2026, 12, 12, 15, 4, 10, 12_345_678, time.UTC),
		Values:      map[string]float64{"price": 1.0852}}
	b, err := json.Marshal(a)
	if err != nil {
		t.Fatal(err)
	}
	s := string(b)
	for _, want := range []string{`"triggered_at":"2026-12-12T15:00:00.480Z"`, `"detected_at":"2026-12-12T15:04:10.012Z"`, `"values":{"price":1.0852}`} {
		if !strings.Contains(s, want) {
			t.Errorf("%s lacks %s", s, want)
		}
	}
	if strings.Contains(s, "received_at") || strings.Contains(s, "user_id") || strings.Contains(s, "info") {
		t.Errorf("%s: empty received_at/info and the user id must be left out", s)
	}
}

func TestParseSince(t *testing.T) {
	want := time.Date(2026, 12, 12, 15, 0, 0, 0, time.UTC)
	for _, in := range []string{"2026-12-12T15:00:00Z", "2026-12-12T19:00:00+04:00", "1797087600", "1797087600000"} {
		got, err := ParseSince(in)
		if err != nil || !got.Equal(want) {
			t.Errorf("ParseSince(%q) = %s, %v", in, got, err)
		}
	}
	if got, err := ParseSince(""); err != nil || !got.IsZero() {
		t.Errorf("empty since = %s, %v; want the beginning", got, err)
	}
	if _, err := ParseSince("yesterday"); err == nil || !strings.Contains(err.Error(), "RFC 3339") {
		t.Errorf("a bad since must say which formats work, got %v", err)
	}
}
