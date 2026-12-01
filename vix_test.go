package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestVIXSessionMergesHistoryAndReplayWithoutTouchingLiveQuote(t *testing.T) {
	start := ny("2026-11-27 09:30").UTC()
	end := start.Add(210 * time.Minute)
	m := newMarket(testConfig())
	m.setChart(&benchmarkChart{Start: start, End: end})
	m.setIndex("VIX", 22, end.Add(15*time.Minute))
	openMinute := start.Add(time.Minute)
	m.setIndex("VIX", 21, openMinute.Add(15*time.Second))
	m.setIndex("VIX", 20, openMinute)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		user, pass, ok := r.BasicAuth()
		if !ok || user != "test-key" || pass != "" || q.Get("schema") != "ohlcv-1m" || q.Get("symbols") != "VIX" || q.Get("end") != end.Format(time.RFC3339) {
			t.Errorf("incorrect history request")
		}
		fmt.Fprintf(w, `{"hd":{"ts_event":"%d"},"open":"20000000000","close":"20500000000"}`+"\n", openMinute.UnixNano())
	}))
	defer server.Close()
	d := databento{key: "test-key"}
	bars, err := d.historyVIX(context.Background(), server.Client(), server.URL, start, end)
	if err != nil || len(bars) != 1 {
		t.Fatal(bars, err)
	}
	m.vixBook.addHistory(bars)
	m.setIndex("VIX", 20.1, openMinute.Add(30*time.Second))
	result := m.snapshot(end.Add(30 * time.Minute))
	day := result.VIXChart.Current
	if *day.Open != 20 || len(day.Closes) != 210 || day.Closes[0] != nil || *day.Closes[1] != 20.5 || day.Closes[2] != nil {
		t.Fatalf("bad VIX session: %+v", day)
	}
	if *result.Indices[0].Value != 22 {
		t.Fatal("history replaced live headline")
	}
	later := start.AddDate(0, 0, 3)
	m.setChart(&benchmarkChart{Start: later, End: later.Add(390 * time.Minute), Prior: &priorSession{Start: start, End: end}})
	m.setIndex("VIX", 19, later.Add(30*time.Minute))
	got := m.snapshot(later.Add(30 * time.Minute)).VIXChart
	if got.Current.Open != nil || len(got.Current.Closes) != 31 || *got.Prior.Open != 20 {
		t.Fatal("missing open or half-day rollover misrepresented")
	}
}
