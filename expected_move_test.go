package main

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"
)

func TestLiveMoveIndependentOfSpentHistoryBudget(t *testing.T) {
	cfg := testConfig()
	cfg.statePath = filepath.Join(t.TempDir(), "session.json")
	cfg.openingBudget = .01
	cfg.dbKey = "historical-test-key"
	now := ny("2026-12-04 12:00")
	premium := 2.
	var live, paid int
	host := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1beta1/options/snapshots/SPY":
			live++
			if r.URL.Query().Get("expiration_date") != "2026-12-04" || r.URL.Query().Get("feed") != "opra" {
				t.Error(r.URL.Query())
			}
			rows := map[string]any{}
			for i := 98; i <= 102; i++ {
				for _, side := range []string{"C", "P"} {
					rows[fmt.Sprintf("SPY261204%s%08d", side, i*1000)] = map[string]any{"latestQuote": stockQuote{now, premium - .01, premium + .01}}
				}
			}
			json.NewEncoder(w).Encode(map[string]any{"snapshots": rows})
		case "/v2/stocks/quotes/latest":
			json.NewEncoder(w).Encode(map[string]any{"quotes": map[string]stockQuote{"SPY": {now, 99.99, 100.01}}})
		default:
			paid++
			t.Error("unexpected request", r.URL)
		}
	}))
	defer host.Close()
	m := newMarket(cfg)
	m.calendar = calendarFixture()
	a := alpaca{cfg: cfg, client: host.Client(), dataURL: host.URL, accountURL: host.URL}
	s := newMoveService(m, &a)
	s.now = func() time.Time { return now }
	s.dbURL = host.URL
	path := filepath.Join(s.dir, "SPY", "2026-12-04.opening.json")
	if err := saveLedger(path, openingLedger{Spent: .01, Tried: map[int]bool{1: true}}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		view, err := s.get(context.Background(), "SPY", now, false)
		if err != nil || view.Status != "ok" || view.OpeningStatus != "budget_limit" || view.Opening != nil || view.Remaining == nil || math.Abs(view.Remaining.Dollars-2*premium) > 1e-8 {
			t.Fatalf("%+v %v", view, err)
		}
		premium++
		now = now.Add(20 * time.Second)
	}
	if live != 2 || paid != 0 || len(s.queue) != 0 {
		t.Fatal(live, paid, len(s.queue))
	}
	if _, state, err := s.historicalOpening(context.Background(), "SPY", m.calendar.Days[4], now); err != nil || state != "budget_limit" {
		t.Fatal(state, err)
	}
	// Replay uses only what was observable at the specified instant.
	previous, err := s.get(context.Background(), "SPY", now.Add(-30*time.Second), true)
	if err != nil || previous.Remaining == nil || math.Abs(previous.Remaining.Dollars-4) > 1e-8 {
		t.Fatal(previous, err)
	}

	// A missing paid opening also cannot prevent capture during the live opening window.
	now = ny("2026-12-04 09:31")
	s.dir = t.TempDir()
	path = filepath.Join(s.dir, "SPY", "2026-12-04.opening.json")
	if err := saveLedger(path, openingLedger{Spent: .01}); err != nil {
		t.Fatal(err)
	}
	open, err := s.get(context.Background(), "SPY", now, false)
	if err != nil || open.OpeningStatus != "ok" || open.Opening == nil || open.Remaining == nil || open.Opening.Dollars != open.Remaining.Dollars {
		t.Fatalf("live opening with spent budget: %+v, %v", open, err)
	}
	now = now.Add(10 * time.Minute)
	premium++
	later, err := s.get(context.Background(), "SPY", now, false)
	if err != nil || later.Opening == nil || later.Remaining == nil || later.Opening.Dollars != open.Opening.Dollars || later.Remaining.Dollars <= later.Opening.Dollars || paid != 0 || len(s.queue) != 0 {
		t.Fatalf("fixed opening and refreshed remaining with spent budget: %+v, paid requests %d, %v", later, paid, err)
	}
}

func TestSixLegQuality(t *testing.T) {
	now := ny("2026-12-04 09:31")
	open := now.Add(-time.Minute)
	spot := stockQuote{now, 99.99, 100.01}
	q := func(p float64) stockQuote { return stockQuote{now, p - .01, p + .01} }
	book := map[int]optionPair{98000: {put: q(1)}, 99000: {put: q(2)}, 100000: {put: q(3), call: q(4)}, 101000: {call: q(2)}, 102000: {call: q(1)}}
	check := weightedMove(spot, book, open, now)
	if check == nil || math.Abs(check.Dollars-5.6) > 1e-8 {
		t.Fatal(check)
	}
	for _, bad := range []stockQuote{{now, 3, 2}, {now, 1, 2}, {now.Add(-11 * time.Second), 2, 2.01}, {now.Add(time.Second), 2, 2.01}, {}} {
		book[101000] = optionPair{call: bad}
		if weightedMove(spot, book, open, now) != nil {
			t.Fatal(bad)
		}
	}
}
