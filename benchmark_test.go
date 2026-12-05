package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestSessionChartBackfillAndRollover(t *testing.T) {
	day := time.Date(2026, 11, 27, 0, 0, 0, 0, time.UTC)
	at := day.Add(17 * time.Hour)
	var starts []string
	var failPage bool
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		switch r.URL.Path {
		case "/v2/calendar":
			if q.Get("end") == "2026-11-30" {
				fmt.Fprint(w, `[{"date":"2026-11-30","open":"09:30","close":"16:00"}]`)
				return
			}
			fmt.Fprint(w, `[{"date":"2026-11-25","open":"09:30","close":"16:00"},{"date":"2026-11-27","open":"09:30","close":"13:00"}]`)
		case "/v2/stocks/bars":
			if q.Get("feed") != "sip" || q.Get("timeframe") != "1Min" {
				t.Error("incorrect market data query")
			}
			if q.Get("page_token") == "" {
				starts = append(starts, q.Get("start"))
				fmt.Fprint(w, `{"bars":{"SPY":[{"t":"2026-11-25T20:59:00Z","c":99},{"t":"2026-11-27T14:29:00Z","c":999},{"t":"2026-11-27T14:30:00Z","c":100}]},"next_page_token":"more"}`)
			} else if failPage {
				w.WriteHeader(503)
			} else {
				fmt.Fprint(w, `{"bars":{"SPY":[{"t":"2026-11-27T16:59:00Z","c":103},{"t":"2026-11-27T17:59:00Z","c":104},{"t":"2026-11-27T18:00:00Z","c":999}]},"next_page_token":null}`)
			}
		default:
			t.Error(r.URL.Path)
		}
	}))
	defer api.Close()
	c := testConfig()
	m := newMarket(c)
	a := alpaca{cfg: c, accountURL: api.URL, dataURL: api.URL, client: api.Client()}
	s := stock{}
	s.Trade.Price = 103
	s.Trade.Time = at
	a.updateChart(context.Background(), m, s)
	initial := m.snapshot(at).BenchmarkChart
	if initial == nil || len(initial.Closes["SPY"]) != 150 || *initial.Closes["SPY"][0] != 100 || initial.Closes["SPY"][1] != nil || *initial.Closes["SPY"][149] != 103 {
		t.Fatal("missing opening history, gap, or midday bar")
	}
	a.updateChart(context.Background(), m, s)
	if initial.Prior == nil || *initial.Prior.Closes["SPY"][389] != 99 || len(starts) != 2 || starts[1] != "2026-11-27T14:30:00Z" {
		t.Fatal(starts)
	}
	s.Trade.Time = at.Add(2 * time.Hour)
	failPage = true
	a.updateChart(context.Background(), m, s)
	if m.snapshot(at).BenchmarkChart != initial {
		t.Fatal("published incomplete page")
	}
	failPage = false
	a.updateChart(context.Background(), m, s)
	finished := m.snapshot(at).BenchmarkChart
	if starts[len(starts)-1] != "2026-11-27T16:58:00Z" || len(finished.Closes["SPY"]) != 210 || *finished.Closes["SPY"][209] != 104 || !finished.End.Equal(day.Add(18*time.Hour)) {
		t.Fatal("early close or overlap incorrect")
	}
	s.Trade.Time = day.AddDate(0, 0, 3).Add(13 * time.Hour)
	a.updateChart(context.Background(), m, s)
	beforeOpen := m.snapshot(at).BenchmarkChart
	if len(beforeOpen.Closes["SPY"]) != 0 || !beforeOpen.Through.Equal(beforeOpen.Start) {
		t.Fatal("carried Friday prices into Monday premarket")
	}
}

func TestSectorReturnsUseComparableSPY(t *testing.T) {
	c := testConfig()
	c.equities = []string{"DIA", "XLK"}
	m := newMarket(c)
	at := time.Now().UTC()
	older := at.Add(-3 * time.Minute)
	level, spy, tech := 100.0, 0.8, 1.1
	m.setEquitiesLocked(map[string]quote{"SPY": {Symbol: "SPY", Value: &level, ChangePct: &spy, AsOf: &at}, "XLK": {Symbol: "XLK", Value: &level, ChangePct: &tech, AsOf: &at}, "XLI": {Symbol: "XLI", Value: &level, ChangePct: &tech, AsOf: &older}})
	m.status("alpaca", "ok", "")
	m.status("sectors", "partial", "")
	d := m.snapshot(at)
	if len(d.Sectors) != 11 || len(d.Equities) != 2 || d.SectorBenchmark.Symbol != "SPY" {
		t.Fatal("incorrect sector coverage or watchlist")
	}
	for _, s := range d.Sectors {
		if s.Symbol == "XLK" {
			if s.VsSPY == nil || *s.VsSPY < 0.2999 || *s.VsSPY > 0.3001 {
				t.Fatal("incorrect relative return")
			}
		} else if s.VsSPY != nil {
			t.Fatal("published relative return for missing or stale sector")
		}
	}
}
