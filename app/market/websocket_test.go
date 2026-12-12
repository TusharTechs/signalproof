package market

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// fakeFeed is a Twelve Data price WebSocket: it records subscriptions, sends a price
// for every subscribed symbol, refuses "BAD", and drops the first connection.
type fakeFeed struct {
	mu       sync.Mutex
	sessions int
	subs     [][]string // symbols of each subscribe message, in order
	keys     []string
}

func (f *fakeFeed) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	conn, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer func() { _ = conn.Close() }()
	f.mu.Lock()
	f.sessions++
	session := f.sessions
	f.keys = append(f.keys, r.URL.Query().Get("apikey"))
	f.mu.Unlock()
	for {
		var msg struct {
			Action string            `json:"action"`
			Params map[string]string `json:"params"`
		}
		if err := conn.ReadJSON(&msg); err != nil {
			return
		}
		if msg.Action != "subscribe" {
			continue
		}
		syms := strings.Split(msg.Params["symbols"], ",")
		f.mu.Lock()
		f.subs = append(f.subs, syms)
		f.mu.Unlock()
		var ok, fails []map[string]string
		for _, s := range syms {
			if s == "BAD" {
				fails = append(fails, map[string]string{"symbol": s})
			} else {
				ok = append(ok, map[string]string{"symbol": s})
			}
		}
		_ = conn.WriteJSON(map[string]any{"event": "subscribe-status", "status": "ok", "success": ok, "fails": fails})
		for _, s := range syms {
			if s != "BAD" {
				_ = conn.WriteJSON(map[string]any{"event": "price", "symbol": s, "price": 1.0852, "timestamp": 1797087600})
			}
		}
		if session == 1 {
			return // drop the first connection: the client must reconnect and resubscribe
		}
	}
}

func TestStreamSubscribesReconnectsAndResubscribes(t *testing.T) {
	feed := &fakeFeed{}
	srv := httptest.NewServer(feed)
	defer srv.Close()

	var mu sync.Mutex
	var ticks []Tick
	got := make(chan struct{}, 16)
	s := NewStream("ws"+strings.TrimPrefix(srv.URL, "http"), "secret-key", func(t Tick) {
		mu.Lock()
		ticks = append(ticks, t)
		mu.Unlock()
		got <- struct{}{}
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	s.Subscribe("EUR/USD", "BAD")
	s.Subscribe("EUR/USD") // a second holder: still one subscription

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go s.Run(ctx)
	for range 2 { // one tick per session
		select {
		case <-got:
		case <-time.After(10 * time.Second):
			t.Fatal("no tick from the feed")
		}
	}

	mu.Lock()
	first := ticks[0]
	mu.Unlock()
	if first.Symbol != "EUR/USD" || first.Price != 1.0852 || !first.Time.Equal(time.Unix(1797087600, 0)) || first.Received.IsZero() {
		t.Errorf("tick = %+v", first)
	}
	st := s.Status()
	if st.Reconnects < 1 || st.Symbols != 2 || !slices.Equal(st.Refused, []string{"BAD"}) {
		t.Errorf("status = %+v, want a reconnect, 2 symbols and BAD refused", st)
	}
	feed.mu.Lock()
	defer feed.mu.Unlock()
	if len(feed.subs) < 2 {
		t.Fatalf("subscribe messages = %v, want one per session", feed.subs)
	}
	for i, subs := range feed.subs[:2] {
		subs = slices.Sorted(slices.Values(subs))
		if !slices.Equal(subs, []string{"BAD", "EUR/USD"}) {
			t.Errorf("session %d subscribed %v, want every held symbol once", i+1, subs)
		}
	}
	if feed.keys[0] != "secret-key" {
		t.Errorf("the API key must be sent on connect")
	}
	s.Unsubscribe("BAD")
	if st := s.Status(); len(st.Refused) != 0 || st.Symbols != 1 {
		t.Errorf("after unsubscribing BAD: %+v", st)
	}
}
