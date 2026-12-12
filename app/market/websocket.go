package market

import (
	"context"
	"encoding/json"
	"log/slog"
	"math/rand/v2"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
)

// Tick is one price observation, from the WebSocket or from /eval/ticks.
type Tick struct {
	Symbol   string    `json:"symbol"`
	Price    float64   `json:"price"`
	Time     time.Time `json:"timestamp"` // the provider's tick time: triggered_at
	Received time.Time `json:"-"`         // when the engine received it: engine latency starts here
}

// TickSink receives live ticks. It may block: that is the backpressure on the socket.
type TickSink func(Tick)

// Stream keeps one WebSocket connection to Twelve Data with the wanted subscriptions,
// reconnecting with capped exponential backoff and resubscribing everything.
type Stream struct {
	url  string
	key  string
	sink TickSink
	log  *slog.Logger

	mu      sync.Mutex
	conn    *websocket.Conn
	symbols map[string]int  // symbol -> number of holders
	refused map[string]bool // symbols the provider refused to subscribe

	connected   atomic.Bool
	reconnects  atomic.Int64
	ticks       atomic.Int64
	lastTickUTC atomic.Int64
}

// NewStream builds a stream; url is normally wss://ws.twelvedata.com/v1/quotes/price.
func NewStream(url, key string, sink TickSink, log *slog.Logger) *Stream {
	return &Stream{url: url, key: key, sink: sink, log: log, symbols: map[string]int{}, refused: map[string]bool{}}
}

// StreamStatus is reported by the status endpoint and the UI.
type StreamStatus struct {
	Connected  bool      `json:"connected"`
	Symbols    int       `json:"symbols"`
	Reconnects int64     `json:"reconnects"`
	Ticks      int64     `json:"ticks"`
	LastTick   time.Time `json:"last_tick,omitempty"`
	Refused    []string  `json:"refused,omitempty"` // symbols the provider would not stream
}

// Status returns a snapshot.
func (s *Stream) Status() StreamStatus {
	s.mu.Lock()
	n := len(s.symbols)
	refused := make([]string, 0, len(s.refused))
	for sym := range s.refused {
		refused = append(refused, sym)
	}
	s.mu.Unlock()
	sort.Strings(refused)
	st := StreamStatus{Connected: s.connected.Load(), Symbols: n, Reconnects: s.reconnects.Load(), Ticks: s.ticks.Load(), Refused: refused}
	if ms := s.lastTickUTC.Load(); ms > 0 {
		st.LastTick = time.UnixMilli(ms).UTC()
	}
	return st
}

// Subscribe adds holders for symbols and subscribes the new ones.
func (s *Stream) Subscribe(symbols ...string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var fresh []string
	for _, sym := range symbols {
		if s.symbols[sym] == 0 {
			fresh = append(fresh, sym)
		}
		s.symbols[sym]++
	}
	s.sendLocked("subscribe", fresh)
}

// Unsubscribe drops holders and unsubscribes symbols nobody holds.
func (s *Stream) Unsubscribe(symbols ...string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var gone []string
	for _, sym := range symbols {
		if s.symbols[sym] == 0 {
			continue
		}
		s.symbols[sym]--
		if s.symbols[sym] == 0 {
			delete(s.symbols, sym)
			delete(s.refused, sym)
			gone = append(gone, sym)
		}
	}
	s.sendLocked("unsubscribe", gone)
}

func (s *Stream) sendLocked(action string, symbols []string) {
	if s.conn == nil || len(symbols) == 0 {
		return
	}
	msg := map[string]any{"action": action, "params": map[string]string{"symbols": strings.Join(symbols, ",")}}
	_ = s.conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
	if err := s.conn.WriteJSON(msg); err != nil {
		s.log.Warn("websocket write failed", "action", action, "err", err)
		_ = s.conn.Close()
	}
}

// Run connects and reads until ctx is done.
func (s *Stream) Run(ctx context.Context) {
	if s.key == "" {
		s.log.Warn("TWELVEDATA_API_KEY is not set: live stream disabled")
		return
	}
	backoff := 500 * time.Millisecond
	for ctx.Err() == nil {
		start := time.Now()
		err := s.session(ctx)
		s.connected.Store(false)
		if ctx.Err() != nil {
			return
		}
		if time.Since(start) > time.Minute {
			backoff = 500 * time.Millisecond
		}
		s.reconnects.Add(1)
		wait := backoff + time.Duration(rand.Int64N(int64(backoff/2)+1))
		s.log.Warn("websocket disconnected, reconnecting", "err", err, "in", wait.Round(time.Millisecond))
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
		backoff = min(backoff*2, 8*time.Second)
	}
}

type wsMessage struct {
	Event     string          `json:"event"`
	Symbol    string          `json:"symbol"`
	Price     json.Number     `json:"price"`
	Timestamp json.Number     `json:"timestamp"`
	Status    string          `json:"status"`
	Fails     json.RawMessage `json:"fails"`
	Success   json.RawMessage `json:"success"`
	Message   string          `json:"message"`
}

func (s *Stream) session(ctx context.Context) error {
	dialCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	conn, resp, err := websocket.DefaultDialer.DialContext(dialCtx, s.url+"?apikey="+s.key, nil)
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if err != nil {
		return redact(err)
	}
	s.mu.Lock()
	s.conn = conn
	all := make([]string, 0, len(s.symbols))
	for sym := range s.symbols {
		all = append(all, sym)
	}
	s.sendLocked("subscribe", all)
	s.mu.Unlock()
	s.connected.Store(true)
	s.log.Info("websocket connected", "symbols", len(all))

	done := make(chan struct{})
	defer func() {
		close(done)
		s.mu.Lock()
		s.conn = nil
		s.mu.Unlock()
		_ = conn.Close()
	}()
	go func() { // heartbeat, as the API asks, and close on shutdown
		t := time.NewTicker(10 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-done:
				return
			case <-ctx.Done():
				_ = conn.Close()
				return
			case <-t.C:
				s.mu.Lock()
				_ = conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
				err := conn.WriteJSON(map[string]string{"action": "heartbeat"})
				s.mu.Unlock()
				if err != nil {
					_ = conn.Close()
					return
				}
			}
		}
	}()

	for {
		_ = conn.SetReadDeadline(time.Now().Add(30 * time.Second))
		_, data, err := conn.ReadMessage()
		if err != nil {
			return err
		}
		var m wsMessage
		dec := json.NewDecoder(strings.NewReader(string(data)))
		dec.UseNumber()
		if err := dec.Decode(&m); err != nil {
			continue
		}
		s.log.Debug("websocket message", "raw", string(data))
		switch m.Event {
		case "price":
			p, err1 := m.Price.Float64()
			ts, err2 := m.Timestamp.Float64()
			if err1 != nil || err2 != nil || m.Symbol == "" || p <= 0 {
				continue
			}
			t := time.UnixMilli(int64(ts * 1000)).UTC()
			s.ticks.Add(1)
			s.lastTickUTC.Store(time.Now().UnixMilli())
			s.sink(Tick{Symbol: m.Symbol, Price: p, Time: t, Received: time.Now().UTC()})
		case "subscribe-status":
			s.log.Info("subscribe status", "status", m.Status, "success", string(m.Success), "fails", string(m.Fails))
			var fails []struct {
				Symbol string `json:"symbol"`
			}
			if json.Unmarshal(m.Fails, &fails) == nil && len(fails) > 0 {
				s.mu.Lock()
				for _, f := range fails {
					if s.symbols[f.Symbol] > 0 {
						s.refused[f.Symbol] = true
					}
				}
				s.mu.Unlock()
			}
		case "heartbeat":
		default:
			if m.Status == "error" || m.Message != "" {
				s.log.Warn("websocket message", "event", m.Event, "status", m.Status, "message", m.Message)
			}
		}
	}
}
