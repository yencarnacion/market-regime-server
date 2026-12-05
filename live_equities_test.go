package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestLiveDashboardBetweenSnapshotSweeps(t *testing.T) {
	cfg := testConfig()
	cfg.universe = []string{"A", "B"}
	m := newMarket(cfg)
	m.calendar = calendarFixture()
	now := ny("2026-12-07 10:00")
	s := m.calendar.session(now, cfg)
	const day, prev = "2026-12-07", "2026-12-04"
	reference := stock{
		Trade:    stockTrade{now.Add(-5 * time.Second), 100},
		Daily:    bar{Time: *s.Start, VWAP: 100, Volume: 10},
		Previous: bar{Time: ny(prev + " 16:00"), Close: 100},
	}
	stocks := map[string]stock{"A": reference, "B": reference}
	quotes := map[string]quote{}
	for _, sym := range m.watch {
		stocks[sym] = reference
		quotes[sym] = equityQuote(sym, 100, reference.Trade.Time, reference, s, day, prev, now)
	}
	m.seedLiveWatchLocked(s, day, prev, stocks)
	originalSubscription := m.live.changed
	m.seedLiveBreadth(cfg.universe, stocks)
	m.setEquitiesLocked(quotes)
	m.setBreadth(calculateBreadth(stocks, cfg.universe, s, prev))
	m.phaseStart = *s.Start
	m.live.tape = syntheticTape(*s.Start, 1)
	m.status("alpaca_stream", "ok", "")
	m.status("breadth", "error", "snapshot refresh failed")
	tick := func(sym string, price float64, at time.Time) alpacaEvent {
		return alpacaEvent{Type: "t", Symbol: sym, At: at, Price: price, Conditions: []string{"@"}}
	}
	trades := []alpacaEvent{tick("SPY", 101, now), tick("ONEQ", 105, now), tick("A", 102, now), tick("B", 98, now)}
	for _, sector := range sectors {
		trades = append(trades, tick(sector.symbol, 103, now))
	}
	m.applyLiveTrades(trades, m.live.changed, now)
	d := m.snapshot(now)
	if d.SectorBenchmark.Value == nil || *d.SectorBenchmark.Value != 101 || d.NasdaqETF.ChangePct == nil || *d.NasdaqETF.ChangePct != 5 ||
		d.Sectors[0].VsSPY == nil || *d.Sectors[0].VsSPY != 2 {
		t.Fatal(d.SectorBenchmark, d.NasdaqETF, d.Sectors[0])
	}
	b := d.Breadth
	if b.State != "current" || b.Advancing != 1 || b.Declining != 1 || b.Unchanged != 0 || b.AboveVWAP != 1 ||
		b.FreshCompared != 2 || b.FreshAdvancing != 1 || b.AsOf == nil || !b.AsOf.Equal(now) {
		t.Fatal(b)
	}
	if d.Regime.AsOf == nil || !d.Regime.AsOf.Equal(m.live.tape.through) || d.Regime.Bias != "bullish" {
		t.Fatal(d.Regime)
	}
	next := now.Add(time.Second)
	oddLot := tick("A", 50, next)
	oddLot.Conditions = []string{"@", "I"}
	m.applyLiveTrades([]alpacaEvent{tick("A", 50, next)}, originalSubscription, next)
	m.applyLiveTrades([]alpacaEvent{oddLot, tick("A", 50, now.Add(-time.Second)), tick("B", 100, next)}, m.live.changed, next)
	// A late reconciliation and a missing member must not roll back the trades.
	m.seedLiveBreadth(cfg.universe, map[string]stock{"B": reference})
	d = m.snapshot(next)
	if d.Breadth.Advancing != 1 || d.Breadth.Unchanged != 1 || d.Breadth.Declining != 0 || d.Breadth.AboveVWAP != 1 ||
		!d.Breadth.AsOf.Equal(next) || !d.Regime.AsOf.Equal(m.live.tape.through) {
		t.Fatal(d.Breadth, d.Regime)
	}
	m.applyLiveTrades([]alpacaEvent{tick("ONEQ", 900, *s.End)}, m.live.changed, *s.End)
	if m.live.trades["ONEQ"].Price != 105 || m.snapshot(*s.End).NasdaqETF.State == "current" {
		t.Fatal("regular session trade leaked across the closing boundary")
	}
}

func TestOvernightSocketReceivesWatchlistQuotes(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	start, end := now.Add(-time.Hour), now.Add(time.Hour)
	cfg := testConfig()
	m := newMarket(cfg)
	m.seedLiveWatchLocked(sessionInfo{Phase: "overnight", Feed: "boats", Start: &start, End: &end}, "", "", nil)
	events := []alpacaEvent{
		{Type: "q", Symbol: "SPY", Bid: 100, Ask: 101, At: now.Add(-time.Second)},
		{Type: "q", Symbol: "SPY", Bid: 1, Ask: 2, At: now.Add(-2 * time.Second)},
		{Type: "q", Symbol: "QQQ", Bid: 51, Ask: 52, At: now.Add(-time.Second)},
		{Type: "q", Symbol: "QQQ", Bid: 51, Ask: 0, At: now},
		{Type: "q", Symbol: "X", Bid: 20, Ask: 21, At: now},
	}
	host := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var upgrader websocket.Upgrader
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.Close()
		if err := conn.WriteJSON([]alpacaEvent{{Type: "success", Message: "authenticated"}}); err != nil {
			t.Error(err)
			return
		}
		var sub struct {
			Action         string
			Trades, Quotes []string
		}
		if err := conn.ReadJSON(&sub); err != nil || sub.Action != "subscribe" || !slices.Equal(sub.Trades, m.watch) || !slices.Equal(sub.Quotes, m.watch) {
			t.Error("wrong overnight subscription", sub, err)
			return
		}
		if err := conn.WriteJSON([]alpacaEvent{{Type: "subscription", Trades: m.watch, Quotes: m.watch}}); err != nil {
			t.Error(err)
			return
		}
		if err := conn.WriteJSON(events); err != nil {
			t.Error(err)
		}
	}))
	defer host.Close()
	a := alpaca{cfg: cfg}
	_ = a.readTrades(context.Background(), m, "ws"+strings.TrimPrefix(host.URL, "http"), m.watch, m.watch, m.live.changed)
	if q := m.live.quotes["SPY"]; q.Bid != 100 || !q.twoSided() || m.live.trades["SPY"].Price != 0 {
		t.Fatal("quote-only update", q)
	}
	if m.live.quotes["QQQ"].twoSided() || len(m.live.quotes) != 2 || m.sources["alpaca_stream"].Status != "ok" {
		t.Fatal(m.live.quotes, m.sources)
	}
}

func TestAlpacaTradeWireFormat(t *testing.T) {
	var e alpacaEvent
	err := json.Unmarshal([]byte(`{"T":"t","S":"ONEQ","s":100,"p":97.27,"t":"2026-12-02T15:50:01.033Z","c":["@","F"],"z":"C"}`), &e)
	if err != nil || !e.eligible() || e.Symbol != "ONEQ" || e.Price != 97.27 {
		t.Fatal(e, err)
	}
	e.Conditions = []string{"@", "Z"}
	if e.eligible() {
		t.Fatal("out-of-sequence trade accepted")
	}
}

func TestBreadthStatusFollowsPublishedLiveObservations(t *testing.T) {
	cfg := testConfig()
	cfg.universe = []string{"A", "B"}
	m := newMarket(cfg)
	m.calendar = calendarFixture()
	now := ny("2026-12-07 10:00")
	s := m.calendar.session(now, cfg)
	prev := ny("2026-12-04 16:00")
	a := stock{Trade: stockTrade{now, 101}, Daily: bar{Time: *s.Start, VWAP: 100, Volume: 25}, Previous: bar{Time: prev, Close: 100}}
	b := a
	b.Trade = stockTrade{prev, 100}
	b.Daily = bar{} // B has yet to report a regular VWAP.
	stocks := map[string]stock{"A": a, "B": b}
	m.seedLiveWatchLocked(s, s.TradeDate, marketDate(prev), stocks)
	m.seedLiveBreadth(cfg.universe, stocks)
	m.setBreadth(calculateBreadth(stocks, cfg.universe, s, marketDate(prev)))
	m.status("alpaca_stream", "ok", "")
	check := func(at time.Time, status, detail string) {
		t.Helper()
		d := m.snapshot(at)
		if got := d.Sources["breadth"]; got != (source{status, detail}) {
			t.Fatalf("got %+v with breadth %+v", got, d.Breadth)
		}
	}
	check(now, "partial", "A/D 1/2 · VWAP 1/2 · awaiting a regular-session price for 1")
	next := now.Add(time.Second)
	m.applyLiveTrades([]alpacaEvent{{Type: "t", Symbol: "B", Price: 102, At: next}}, m.live.changed, next)
	check(next, "partial", "A/D 2/2 · VWAP 1/2")
	b.Daily = a.Daily
	stocks["B"] = b
	m.seedLiveBreadth(cfg.universe, stocks)
	check(next, "ok", "A/D 2/2 · VWAP 2/2")
	check(next.Add(cfg.staleAfter+time.Second), "partial", "A/D 2/2 · VWAP 2/2 · prices are stale")
	m.status("breadth", "error", "snapshot refresh failed")
	check(next, "error", "snapshot refresh failed")
}
