package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func ny(t string) time.Time {
	at, err := time.ParseInLocation("2006-01-02 15:04", t, marketZone)
	if err != nil {
		panic(err)
	}
	return at.UTC()
}
func calendarFixture() exchangeCalendar {
	cal := exchangeCalendar{From: "2026-11-24", Until: "2027-01-05"}
	for _, date := range []string{"2026-11-25", "2026-11-27", "2026-11-30", "2026-12-03", "2026-12-04", "2026-12-07", "2026-12-08", "2026-12-23", "2026-12-24", "2026-12-28"} {
		h := "16:00"
		if date == "2026-11-27" || date == "2026-12-24" {
			h = "13:00"
		}
		cal.Days = append(cal.Days, tradingDay{date, ny(date + " 09:30"), ny(date + " " + h)})
	}
	return cal
}
func TestExchangeAndCoverageBoundaries(t *testing.T) {
	cal := calendarFixture()
	c := testConfig()
	c.nightFeed = "boats"
	for _, tc := range []struct{ at, phase, venue, trade string }{
		{"2026-12-04 20:01", "closed", "closed", ""}, {"2026-12-05 14:00", "closed", "closed", ""},
		{"2026-12-06 19:59", "closed", "closed", ""}, {"2026-12-06 20:00", "overnight", "exchange pause", "2026-12-07"},
		{"2026-12-06 21:00", "overnight", "overnight", "2026-12-07"}, {"2026-12-07 00:01", "overnight", "overnight", "2026-12-07"},
		{"2026-12-07 04:00", "premarket", "premarket", "2026-12-07"}, {"2026-12-07 09:30", "regular", "regular", "2026-12-07"},
		{"2026-12-07 16:00", "afterhours", "afterhours", "2026-12-07"}, {"2026-12-07 20:10", "overnight", "exchange pause", "2026-12-08"},
		{"2026-12-24 13:00", "afterhours", "afterhours", "2026-12-24"}, {"2026-12-24 17:00", "closed", "closed", ""},
		{"2026-12-25 10:00", "closed", "closed", ""}, {"2026-11-29 22:00", "overnight", "ATS only", "2026-11-30"},
	} {
		s := cal.session(ny(tc.at), c)
		if s.Phase != tc.phase || s.Venue != tc.venue || s.TradeDate != tc.trade {
			t.Errorf("%s: %+v", tc.at, s)
		}
	}
	c.nightFeed = "sip"
	s := cal.session(ny("2026-12-06 20:30"), c)
	if s.Phase != "closed" || s.End == nil || !s.End.Equal(ny("2026-12-06 21:00")) || !s.NextOpen.Equal(ny("2026-12-07 09:30")) {
		t.Fatal(s)
	}
	s = cal.session(ny("2026-12-06 21:30"), c)
	if !s.Start.Equal(ny("2026-12-06 21:00")) {
		t.Fatal(s)
	}
}
func syntheticTape(start time.Time, slope int) phaseTape {
	t := phaseTape{start: start, through: start.Add(30 * time.Minute), bars: map[string][]bar{}}
	for _, sym := range []string{"SPY", "QQQ"} {
		for i := 0; i < 30; i++ {
			v := 100 + float64(i*slope)*0.06
			if slope == 0 {
				v = 100 + float64(i%2)*0.12
			}
			t.bars[sym] = append(t.bars[sym], bar{Time: start.Add(time.Duration(i) * time.Minute), Close: v, High: v + .03, Low: v - .03, VWAP: v, Volume: 1000})
		}
	}
	return t
}
func TestRegimeEvidenceAndExpiry(t *testing.T) {
	start := ny("2026-12-07 09:30")
	cfg := testConfig()
	cfg.nightFeed = "boats"
	opening := calendarFixture().session(start, cfg)
	for _, tc := range []struct {
		slope        int
		bias, bo, mr string
	}{{1, "bullish", "favorable", "unfavorable"}, {-1, "bearish", "favorable", "unfavorable"}, {0, "neutral", "unfavorable", "favorable"}} {
		tape := syntheticTape(start, tc.slope)
		pct := float64(tc.slope)
		d := dashboard{}
		for i := 0; i < 11; i++ {
			v := pct
			if tc.slope == 0 && i%2 == 0 {
				v = 1
			}
			d.Sectors = append(d.Sectors, sectorQuote{quote: quote{State: "current", ChangePct: &v, AsOf: &tape.through}})
		}
		r := evaluate(opening, d, tape, tape.through)
		if r.Bias != tc.bias || r.Breakouts != tc.bo || r.Reversion != tc.mr {
			t.Fatalf("%+v", r)
		}
		if r := evaluate(opening, d, tape, tape.through.Add(4*time.Minute)); r.Quality != "insufficient" {
			t.Fatal("stale evidence", r)
		}
		tape.bars["SPY"][27] = bar{}
		tape.bars["SPY"][28] = bar{}
		tape.bars["SPY"][29] = bar{}
		if r := evaluate(opening, d, tape, tape.through); r.Quality != "insufficient" {
			t.Fatal("missing latest quotes")
		}
	}
}
func TestTransitionConfirmationAndCooldown(t *testing.T) {
	at := ny("2026-12-07 10:00")
	s := sessionInfo{TradeDate: "2026-12-07", Phase: "regular"}
	tr := transitionTracker{}
	r := assessment{Bias: "bullish", Breakouts: "favorable", Reversion: "unfavorable", Quality: "supported", AsOf: &at}
	for i := 0; i < 2; i++ {
		if tr.update(r, s, at) != nil || tr.update(r, s, at) != nil {
			t.Fatal("early or repeated signal")
		}
		at = at.Add(time.Minute)
	}
	e := tr.update(r, s, at)
	if e == nil || e.Language != "en" || e.Text != "Equity bias is bullish. Conditions for directional breakouts are favorable. Conditions for reversion to volume-weighted average price are unfavorable." {
		t.Fatal(e)
	}
	r.Bias = "bearish"
	for i := 0; i < 9; i++ {
		at = at.Add(time.Minute)
		if tr.update(r, s, at).ID != e.ID {
			t.Fatal("cooldown")
		}
	}
	at = at.Add(time.Minute)
	if tr.update(r, s, at).ID == e.ID {
		t.Fatal("missing reversal")
	}
	if tr.update(waiting("closed", ""), sessionInfo{Phase: "closed"}, at) != nil {
		t.Fatal("closed alert")
	}
}
func TestFrozenCalendarAndLastSessionRestore(t *testing.T) {
	cfg := testConfig()
	cfg.statePath = filepath.Join(t.TempDir(), "checks", "session.json")
	m := newMarket(cfg)
	m.calendar = calendarFixture()
	at := ny("2026-12-04 16:00")
	pct := 1.2
	m.review = &closeReview{Date: "2026-12-04", Close: at, SPY: &pct, Prices: map[string]float64{"SPY": 100}}
	a := alpaca{cfg: cfg}
	if err := a.save(m); err != nil {
		t.Fatal(err)
	}
	next := newMarket(cfg)
	a.restore(next)
	d := next.snapshot(ny("2026-12-05 13:00"))
	if d.Session.Phase != "closed" || d.Review == nil || *d.Review.SPY != pct || d.Announcement != nil || d.Regime.Quality != "closed" {
		t.Fatal(d.Session, d.Review, d.Regime)
	}
	if d.Review.Prices["SPY"] != 100 {
		t.Fatalf("lost the regular close after restart: %v", d.Review.Prices)
	}
}
func TestOvernightPollUsesTradeDateAndPriorCoreClose(t *testing.T) {
	cfg := testConfig()
	cfg.nightFeed = "boats"
	at := ny("2026-12-06 23:30")
	a := alpaca{cfg: cfg, schedule: calendarFixture()}
	a.schedule.Fetched = marketDate(at)
	m := newMarket(cfg)
	m.calendar = a.schedule
	var snapshots, nightBars int
	host := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		switch r.URL.Path {
		case "/v2/stocks/snapshots":
			snapshots++
			series := map[string]stock{}
			for _, sym := range strings.Split(q.Get("symbols"), ",") {
				x := stock{}
				if q.Get("feed") == "boats" {
					x.Trade.Time = at
					x.Trade.Price = 105
				} else {
					x.Trade.Time = ny("2026-12-04 19:59")
					x.Trade.Price = 101
					x.Daily = bar{Time: ny("2026-12-04 00:00"), Close: 100}
					x.Previous = bar{Time: ny("2026-12-03 00:00"), Close: 99}
				}
				series[sym] = x
			}
			json.NewEncoder(w).Encode(series)
		case "/v2/calendar":
			fmt.Fprint(w, `[{"date":"2026-12-03","open":"09:30","close":"16:00"},{"date":"2026-12-04","open":"09:30","close":"16:00"}]`)
		case "/v2/stocks/bars":
			if q.Get("feed") == "boats" {
				nightBars++
				if q.Get("start") != "2026-12-07T01:00:00Z" {
					t.Error(q)
				}
			}
			fmt.Fprint(w, `{"bars":{}}`)
		default:
			t.Error(r.URL.Path)
		}
	}))
	defer host.Close()
	a.client = host.Client()
	a.dataURL = host.URL
	a.accountURL = host.URL
	a.pollAt(context.Background(), m, at)
	d := m.snapshot(at)
	if snapshots != 2 || nightBars != 1 || d.Session.TradeDate != "2026-12-07" || *d.Equities[0].ChangePct != 5 || d.Review.Date != "2026-12-04" || d.Regime.Quality != "insufficient" || d.Announcement != nil || d.BenchmarkChart == nil || marketDate(d.BenchmarkChart.Start) != "2026-12-04" {
		t.Fatal(snapshots, nightBars, d.Session, d.Equities, d.Regime)
	}
	if d.Review.Prices["SPY"] != 100 || *d.Equities[0].Value != 105 {
		t.Fatalf("overnight price %v, regular closes %v", d.Equities[0].Value, d.Review.Prices)
	}
}
func TestForwardSetupAmbiguityAndExpiry(t *testing.T) {
	makeBar := func(low, high float64) bar { return bar{Close: 100, High: high, Low: low, VWAP: 100, Volume: 100} }
	var r outcomes
	resolveSetup([]bar{makeBar(98, 102)}, true, 101, 99, &r)
	resolveSetup([]bar{makeBar(99.5, 101.5)}, true, 101, 99, &r)
	resolveSetup([]bar{makeBar(99.5, 100.5)}, true, 101, 99, &r)
	resolveSetup([]bar{{}}, true, 101, 99, &r)
	if r.Ambiguous != 1 || r.Hits != 1 || r.Trials != 2 {
		t.Fatal(r)
	}
}
func TestAutoNightCoverageAndDST(t *testing.T) {
	cfg := testConfig()
	cfg.nightFeed = "auto"
	cal := calendarFixture()
	now := ny("2026-12-07 00:15")
	s := cal.session(now, cfg)
	trade := stock{}
	trade.Trade.Price = 100
	trade.Trade.Time = now
	rows := map[string]stock{"SPY": trade}
	if got := chooseOvernight(s, cfg, rows, now); got.Feed != "boats" {
		t.Fatal(got)
	}
	rows["QQQ"] = trade
	got := chooseOvernight(s, cfg, rows, now)
	if got.Feed != "sip" || !got.Start.Equal(ny("2026-12-06 21:00")) {
		t.Fatal(got)
	}
	if got := chooseOvernight(s, cfg, rows, now.Add(3*time.Minute)); got.Feed != "boats" {
		t.Fatal("stale SIP enabled")
	}
	winter := easternHour(ny("2026-12-07 09:30"), -1, 21)
	summer := easternHour(ny("2027-06-07 09:30"), -1, 21)
	if winter.Hour() != 2 || summer.Hour() != 1 {
		t.Fatal("incorrect DST conversion", winter, summer)
	}
	if equityTradeDate(ny("2026-12-06 23:59")) != equityTradeDate(ny("2026-12-07 00:01")) {
		t.Fatal("overnight date split at midnight")
	}
}

func TestOvernightSnapshotsAndFeedHandoff(t *testing.T) {
	cfg := testConfig()
	cfg.nightFeed = "auto"
	now := ny("2026-12-06 20:15")
	a := alpaca{cfg: cfg, schedule: calendarFixture()}
	a.schedule.Fetched = marketDate(now)
	m := newMarket(cfg)
	m.calendar = a.schedule
	var requestFeeds []string
	sipTrading := false
	rejectBOATS := true
	host := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v2/stocks/snapshots":
			feed := r.URL.Query().Get("feed")
			requestFeeds = append(requestFeeds, feed)
			if feed == "boats" && rejectBOATS {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			quotes := map[string]stock{}
			for _, symbol := range []string{"SPY", "QQQ"} {
				x := stock{Quote: stockQuote{now, 101, 102}}
				if feed == "sip" {
					x.Daily = bar{Time: ny("2026-12-04 00:00"), Close: 100}
					x.Previous = bar{Time: ny("2026-12-03 00:00"), Close: 99}
					if !sipTrading {
						x.Quote.Time = ny("2026-12-04 19:59")
					} else {
						x.Quote.Time = now.Add(time.Millisecond)
					}
				}
				quotes[symbol] = x
			}
			if sipTrading {
				time.Sleep(2 * time.Millisecond)
			}
			json.NewEncoder(w).Encode(quotes)
		case "/v2/calendar":
			fmt.Fprint(w, "[]")
		case "/v2/stocks/bars":
			fmt.Fprint(w, `{"bars":{}}`)
		default:
			t.Errorf("unexpected route %s", r.URL.Path)
		}
	}))
	defer host.Close()
	a.client, a.dataURL, a.accountURL = host.Client(), host.URL, host.URL
	check := func(wantFeed, wantRequests string) {
		t.Helper()
		requestFeeds = nil
		a.pollAt(context.Background(), m, now)
		d := m.snapshot(now.Add(time.Second))
		q := d.Equities[0]
		if strings.Join(requestFeeds, ",") != wantRequests || d.EquityFeed != wantFeed || q.BidAsk == nil ||
			q.BidAsk.Feed != wantFeed || q.BidAsk.Bid != 101 || q.BidAsk.State != "current" || q.Value != nil ||
			d.Indices[0].BidAsk != nil || d.Review.Prices["SPY"] != 100 || d.Breadth.ComparedToClose != 0 || d.Announcement != nil {
			t.Fatalf("requests %v, feed %s, equity %+v, book %+v", requestFeeds, d.EquityFeed, q, q.BidAsk)
		}
	}
	check("overnight", "sip,boats,overnight")
	now = now.Add(time.Minute)
	check("overnight", "sip,overnight")
	old := m.live.changed
	now = ny("2026-12-06 21:01")
	sipTrading = true
	check("sip", "sip")
	m.applyLiveTrades([]alpacaEvent{{Type: "q", Symbol: "SPY", At: now.Add(time.Second), Bid: 1, Ask: 2}}, old, now.Add(time.Second))
	if got := m.snapshot(now.Add(3 * time.Minute)).Equities[0].BidAsk; got == nil || got.Bid != 101 || got.State != "stale" {
		t.Fatalf("obsolete subscription overwrote SIP or quote did not age: %+v", got)
	}
	// Explicit BOATS must neither switch to SIP nor retry using indicative quotes.
	a.cfg.nightFeed, m.cfg.nightFeed = "boats", "boats"
	now = now.Add(time.Minute)
	requestFeeds = nil
	a.pollAt(context.Background(), m, now)
	if strings.Join(requestFeeds, ",") != "sip,boats" || m.snapshot(now).Sources["alpaca"].Status != "error" {
		t.Fatal(requestFeeds)
	}
	rejectBOATS = false
	check("boats", "sip,boats")
	if got := m.snapshot(ny("2026-12-07 04:00")).Equities[0].BidAsk; got != nil {
		t.Fatal("overnight book leaked into premarket", got)
	}
}
