package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"
)

func TestHistoryRetainsTwoExchangeSessions(t *testing.T) {
	cal := calendarFixture()
	prior := historyTargets(cal, ny("2026-11-29 21:00"))
	if len(prior) != 2 || prior[0].Date != "2026-11-25" || prior[1].Close != ny("2026-11-27 13:00") {
		t.Fatal(prior)
	}
	next := historyTargets(cal, ny("2026-11-30 09:30"))
	if len(next) != 2 || next[0].Date != prior[1].Date || next[1].prev != prior[1].Date {
		t.Fatal(next)
	}
	var book historyBook
	book.prepare(prior)
	d := prior[1]
	at := d.Close.Add(-50 * time.Second)
	b := breadth{Session: d.Date, AsOf: &at, Advancing: 7, ComparedToClose: 7, State: "current"}
	book.importClose(&closeReview{Date: d.Date, Breadth: &b})
	later := at.Add(40 * time.Second)
	b.AsOf = &later
	book.record(dashboard{GeneratedAt: later, Session: cal.session(later, testConfig()), Breadth: b})
	book.record(dashboard{GeneratedAt: d.Close, Session: cal.session(d.Close, testConfig()), Breadth: b})
	book.prepare(next)
	book.prepare(prior) // a backfill worker might still have an older schedule
	if len(book.data.Sessions) != 2 || book.data.Sessions[1].Date != next[1].Date {
		t.Fatal(book.data)
	}
	rows := book.data.Sessions[0].Observed
	if len(rows) != 1 || !rows[0].At.Equal(later) || rows[0].Breadth.Advancing != 7 {
		t.Fatal(rows)
	}
	c := testConfig()
	c.statePath = filepath.Join(t.TempDir(), "state", "session.json")
	if err := book.save(c); err != nil {
		t.Fatal(err)
	}
	m := newMarket(c)
	m.history.restore(c)
	if m.history.revision() != book.revision() || len(m.history.data.Sessions[0].Observed) != 1 {
		t.Fatal("observations or revision lost on restart")
	}
	handler := (&api{market: m}).handler()
	for _, scope := range []string{"2d", "breadth"} {
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequest("GET", dashboardPath+"?history="+scope, nil))
		var resp struct {
			Sessions []struct{ Observed []map[string]any }
		}
		if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &resp) != nil || len(resp.Sessions) != 2 {
			t.Fatalf("%s: %s", scope, w.Body.String())
		}
		entry := resp.Sessions[0].Observed[0]
		if scope == "breadth" && entry["advancing"] != float64(7) || scope == "2d" && entry["breadth"] == nil {
			t.Fatal(scope, entry)
		}
	}
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, httptest.NewRequest("GET", dashboardPath+"?history=bad", nil))
	if w.Code != http.StatusBadRequest {
		t.Fatal(w.Code)
	}
	c.feed = "iex"
	var incompatible historyBook
	incompatible.restore(c)
	if len(incompatible.data.Sessions) != 0 {
		t.Fatal("mixed feed settings")
	}
}

func TestHistoryBackfillPaginatesAndUsesOnlyElapsedRegularBars(t *testing.T) {
	target := historyTargets(calendarFixture(), ny("2026-11-30 09:40"))[1]
	now := target.Open.Add(10 * time.Minute)
	at := target.Open
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		var bars map[string][]bar
		next := ""
		if q.Get("timeframe") == "1Day" {
			if q.Get("adjustment") != "raw" || q.Get("start") != target.prev {
				t.Error(q)
			}
			base := bar{Time: ny("2026-11-27 00:00"), Close: 10}
			bars = map[string][]bar{"A": {base}, "B": {base}}
		} else if q.Get("page_token") == "" {
			bars = map[string][]bar{"A": {{Time: at, Close: 11, VWAP: 10, Volume: 4}}}
			next = "two"
		} else {
			bars = map[string][]bar{
				"A":   {{Time: at.Add(historyStep), Close: 9, VWAP: 8, Volume: 1}, {Time: now, Close: 100, VWAP: 5, Volume: 5}},
				"B":   {{Time: at, Close: 10, VWAP: 10, Volume: 10}},
				"SPY": {{Time: at, Close: 100, VWAP: 99, Volume: 12}},
			}
		}
		json.NewEncoder(w).Encode(map[string]any{"bars": bars, "next_page_token": next})
	}))
	defer srv.Close()
	c := testConfig()
	c.universe = []string{"A", "B"}
	a := alpaca{cfg: c, client: srv.Client(), dataURL: srv.URL}
	rows, err := a.reconstruct(context.Background(), target, now, []string{"SPY"})
	if err != nil || len(rows) != 2 {
		t.Fatal(rows, err)
	}
	if b := rows[0].Breadth; b.State != "estimated" || b.Advancing != 1 || b.Unchanged != 1 || b.AboveVWAP != 1 || b.ComparedToVWAP != 2 {
		t.Fatal(b)
	}
	if b := rows[1].Breadth; b.Declining != 1 || b.Unchanged != 1 || b.AboveVWAP != 0 || b.ComparedToClose != 2 {
		t.Fatal(b)
	}
	if rows[0].Bars["SPY"].Volume != 12 || rows[0].Prices["SPY"].State != "bar_close" || rows[1].Prices["SPY"].Value != nil || !rows[1].At.Equal(now) {
		t.Fatal(rows)
	}
	var h historyBook
	h.prepare([]historyTarget{target})
	if !h.needsBars(target, now) {
		t.Fatal("missing intervals")
	}
	h.mergeBars(target, now, rows)
	if h.needsBars(target, now) || !h.needsBars(target, now.Add(historyStep)) {
		t.Fatal("backfill cutoff")
	}
}
