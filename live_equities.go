package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"time"

	"github.com/gorilla/websocket"
)

// The slow snapshot collector supplies session references and membership. Trades
// advance prices between scans. market.mu protects this book.
type liveEquities struct {
	session                 sessionInfo
	day, prev               string
	watch, members          map[string]stock
	symbols, breadthSymbols []string
	trades                  map[string]stockTrade
	quotes                  map[string]stockQuote
	changed                 chan struct{}
	breadth                 breadth
	breadthSecond           int64
	tape                    phaseTape
	assessment              assessment
	assessedSecond          int64
	assessedThrough         time.Time
}

func (l *liveEquities) matches(s sessionInfo) bool {
	return l.session.Start != nil && s.Start != nil && l.session.Start.Equal(*s.Start) &&
		l.session.Phase == s.Phase && l.session.Feed == s.Feed && s.Phase != "closed" && s.Phase != "unknown"
}

func (m *market) seedLiveWatchLocked(s sessionInfo, day, prev string, regular map[string]stock) {
	l := &m.live
	if !l.matches(s) {
		if l.changed != nil {
			close(l.changed)
		}
		*l = liveEquities{}
		if s.Start == nil || s.Phase == "closed" || s.Phase == "unknown" {
			return
		}
		l.session = s
		l.changed = make(chan struct{})
		l.symbols = slices.Clone(m.watch)
		l.trades = make(map[string]stockTrade, len(m.watch))
		if s.Phase == "overnight" {
			l.quotes = make(map[string]stockQuote, len(m.watch))
		}
		for _, sym := range m.watch {
			l.trades[sym] = stockTrade{}
		}
	}
	l.day, l.prev = day, prev
	// The bulk collector adds thousands of breadth symbols to regular later.
	l.watch = make(map[string]stock, len(m.watch))
	for _, sym := range m.watch {
		l.watch[sym] = regular[sym]
	}
}

// A newer one-sided or crossed update withdraws the previous two-sided quote.
func (l *liveEquities) recordQuote(symbol string, q stockQuote, now time.Time) {
	if l.quotes == nil {
		return
	}
	if _, wanted := l.watch[symbol]; wanted && q.Time.After(l.quotes[symbol].Time) &&
		!q.Time.Before(*l.session.Start) && q.Time.Before(*l.session.End) && !q.Time.After(now) {
		l.quotes[symbol] = q
	}
}

func (m *market) seedLiveBreadth(symbols []string, regular map[string]stock) {
	m.mu.Lock()
	defer m.mu.Unlock()
	l := &m.live
	if l.session.Phase != "regular" {
		return
	}
	if !slices.Equal(symbols, l.breadthSymbols) {
		l.breadthSymbols = slices.Clone(symbols)
		l.symbols = slices.Concat(m.watch, symbols)
		slices.Sort(l.symbols)
		l.symbols = slices.Compact(l.symbols)
		next := make(map[string]stockTrade, len(l.symbols))
		for _, sym := range l.symbols {
			next[sym] = l.trades[sym]
		}
		l.trades = next
		close(l.changed)
		l.changed = make(chan struct{})
	}
	previous := l.members
	l.members = make(map[string]stock, len(symbols))
	for _, sym := range symbols {
		x := regular[sym]
		if old, ok := previous[sym]; ok && l.trades[sym].Price > 0 {
			price, at := old.price()
			if price > 0 && at.After(x.Trade.Time) {
				x.Trade = stockTrade{at, price}
			}
			if x.Daily.Time.IsZero() {
				x.Daily = old.Daily
			}
			if x.Previous.Time.IsZero() {
				x.Previous = old.Previous
			}
		}
		if tick := l.trades[sym]; tick.Time.After(x.Trade.Time) {
			x.Trade = tick
		}
		l.members[sym] = x
	}
	l.breadthSecond = 0
}

func (l *liveEquities) currentBreadth(now time.Time, staleAfter time.Duration) breadth {
	if l.breadthSecond == now.Unix() || len(l.breadthSymbols) == 0 {
		return l.breadth
	}
	b := calculateBreadth(l.members, l.breadthSymbols, l.session, l.prev)
	for _, x := range l.members {
		price, at := x.price()
		base := x.barOn(l.prev).Close
		if base > 0 && price > 0 && !at.Before(*l.session.Start) && at.Before(*l.session.End) && !at.After(now) && now.Sub(at) <= min(staleAfter, 2*time.Minute) {
			b.FreshCompared++
			if price > base {
				b.FreshAdvancing++
			}
		}
	}
	l.breadth, l.breadthSecond = b, now.Unix()
	return b
}

type alpacaEvent struct {
	Type       string    `json:"T"`
	Symbol     string    `json:"S"`
	Size       float64   `json:"s"`
	At         time.Time `json:"t"`
	Price      float64   `json:"p"`
	Bid        float64   `json:"bp"`
	Ask        float64   `json:"ap"`
	Conditions []string  `json:"c"`
	Tape       string    `json:"z"`
	Message    string    `json:"msg"`
	Code       int       `json:"code"`
	Trades     []string  `json:"trades"`
	Quotes     []string  `json:"quotes"`
}

// Only accept sale conditions eligible to update a consolidated minute close.
// In particular odd lots, corrections and out-of-sequence prints aren't new lasts.
func (e alpacaEvent) eligible() bool {
	if e.Type != "t" || e.Price <= 0 || e.At.IsZero() {
		return false
	}
	for _, c := range e.Conditions {
		switch c {
		case " ", "@", "A", "D", "E", "F", "K", "L", "O", "T", "X", "Y", "5", "6":
		case "B":
			if e.Tape != "C" {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func (m *market) applyLiveTrades(events []alpacaEvent, changed <-chan struct{}, now time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	l := &m.live
	if l.changed != changed || l.session.Start == nil {
		return
	}
	for _, e := range events {
		if e.Type == "q" {
			l.recordQuote(e.Symbol, stockQuote{e.At, e.Bid, e.Ask}, now)
			continue
		}
		last, wanted := l.trades[e.Symbol]
		if !wanted || !e.eligible() || !e.At.After(last.Time) || e.At.Before(*l.session.Start) ||
			(l.session.End != nil && !e.At.Before(*l.session.End)) || e.At.After(now.Add(5*time.Second)) {
			continue
		}
		tick := stockTrade{e.At, e.Price}
		l.trades[e.Symbol] = tick
		if x, ok := l.members[e.Symbol]; ok && e.At.After(x.Trade.Time) {
			x.Trade = tick
			l.members[e.Symbol] = x
		}
	}
}

func (a *alpaca) streamTrades(ctx context.Context, m *market) {
	if a.cfg.keyID == "" || a.cfg.secret == "" {
		m.status("alpaca_stream", "unconfigured", "missing Alpaca credentials")
		return
	}
	delay := 2 * time.Second
	for ctx.Err() == nil {
		m.mu.RLock()
		s, symbols, changed, phase := m.live.session, m.live.symbols, m.live.changed, m.observedSession.Phase
		m.mu.RUnlock()
		if changed == nil || (s.End != nil && !time.Now().Before(*s.End)) {
			if phase == "closed" {
				m.status("alpaca_stream", "closed", "")
			}
			if !pause(ctx, time.Second) {
				return
			}
			continue
		}
		version := "v2"
		if s.Feed == "boats" || s.Feed == "overnight" {
			version = "v1beta1"
		}
		start := time.Now()
		m.status("alpaca_stream", "connecting", "")
		streamCtx := ctx
		var cancel context.CancelFunc
		if s.End != nil {
			streamCtx, cancel = context.WithDeadline(ctx, *s.End)
		}
		var quoteSymbols []string
		if s.Phase == "overnight" {
			quoteSymbols = m.watch
		}
		err := a.readTrades(streamCtx, m, "wss://stream.data.alpaca.markets/"+version+"/"+s.Feed, symbols, quoteSymbols, changed)
		if cancel != nil {
			cancel()
		}
		if ctx.Err() != nil {
			return
		}
		select {
		case <-changed:
			delay = 2 * time.Second
			continue
		default:
		}
		if err != nil {
			m.status("alpaca_stream", "partial", err.Error()+"; using snapshots")
		}
		if time.Since(start) >= time.Minute {
			delay = 2 * time.Second
		}
		select {
		case <-ctx.Done():
			return
		case <-changed:
			delay = 2 * time.Second
		case <-time.After(delay):
			delay = min(60*time.Second, 2*delay)
		}
	}
}

func (a *alpaca) readTrades(ctx context.Context, m *market, endpoint string, symbols, quoteSymbols []string, changed <-chan struct{}) error {
	c, resp, err := websocket.DefaultDialer.DialContext(ctx, endpoint, http.Header{})
	if err != nil {
		if resp != nil {
			resp.Body.Close()
		}
		return errors.New("Alpaca trade stream connection failed")
	}
	defer c.Close()
	done := make(chan struct{})
	defer close(done)
	go func() {
		select {
		case <-ctx.Done():
			c.Close()
		case <-changed:
			c.Close()
		case <-done:
		}
	}()
	c.SetReadLimit(16 << 20)
	c.SetReadDeadline(time.Now().Add(12 * time.Second))
	write := func(v any) error {
		c.SetWriteDeadline(time.Now().Add(5 * time.Second))
		return c.WriteJSON(v)
	}
	for {
		var batch []alpacaEvent
		if err := c.ReadJSON(&batch); err != nil {
			return errors.New("Alpaca trade connection interrupted")
		}
		for _, e := range batch {
			switch e.Type {
			case "success":
				switch e.Message {
				case "connected":
					err = write(map[string]string{"action": "auth", "key": a.cfg.keyID, "secret": a.cfg.secret})
				case "authenticated":
					sub := map[string]any{"action": "subscribe", "trades": symbols}
					if len(quoteSymbols) > 0 {
						sub["quotes"] = quoteSymbols
					}
					err = write(sub)
				}
				if err != nil {
					return errors.New("Alpaca trade subscription failed")
				}
			case "error":
				return fmt.Errorf("Alpaca trade stream error %d", e.Code)
			case "subscription":
				if len(e.Trades) != len(symbols) || len(e.Quotes) != len(quoteSymbols) {
					return errors.New("Alpaca subscription incomplete")
				}
				m.status("alpaca_stream", "ok", "")
			}
		}
		m.applyLiveTrades(batch, changed, time.Now())
		c.SetReadDeadline(time.Now().Add(90 * time.Second))
	}
}
