package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"

	"sort"
	"strings"
	"time"
)

type bar struct {
	Open   float64   `json:"o"`
	High   float64   `json:"h"`
	Low    float64   `json:"l"`
	Time   time.Time `json:"t"`
	Close  float64   `json:"c"`
	VWAP   float64   `json:"vw"`
	Volume int64     `json:"v"`
}

type stockTrade struct {
	Time  time.Time `json:"t"`
	Price float64   `json:"p"`
}

type stockQuote struct {
	Time time.Time `json:"t"`
	Bid  float64   `json:"bp"`
	Ask  float64   `json:"ap"`
}

func (q stockQuote) twoSided() bool {
	return q.Bid > 0 && q.Ask >= q.Bid
}

type stock struct {
	Quote    stockQuote `json:"latestQuote"`
	Trade    stockTrade `json:"latestTrade"`
	Minute   bar        `json:"minuteBar"`
	Daily    bar        `json:"dailyBar"`
	Previous bar        `json:"prevDailyBar"`
}

func (s stock) price() (float64, time.Time) {
	if s.Trade.Price > 0 && !s.Trade.Time.IsZero() && (s.Minute.Close <= 0 || !s.Trade.Time.Before(s.Minute.Time)) {
		return s.Trade.Price, s.Trade.Time.UTC()
	}
	return s.Minute.Close, s.Minute.Time.UTC()
}

func (s stock) barOn(day string) bar {
	if day == "" {
		return bar{}
	}
	if marketDate(s.Daily.Time) == day {
		return s.Daily
	}
	if marketDate(s.Previous.Time) == day {
		return s.Previous
	}
	return bar{}
}

func sessionDates(benchmark stock) (string, string) {
	_, t := benchmark.price()
	day := marketDate(t)
	for _, b := range []bar{benchmark.Daily, benchmark.Previous} {
		if d := marketDate(b.Time); d != "" && d < day {
			return day, d
		}
	}
	return day, ""
}

type alpaca struct {
	cfg                 config
	client              *http.Client
	dataURL, accountURL string
	// Only the polling goroutine owns the session's membership.
	lastSamples           map[string]quote
	sampleDate            string
	schedule              exchangeCalendar
	tape                  phaseTape
	alerts                transitionTracker
	dayStocks             map[string]stock
	boatsDeniedDate       string
	reviewAttempt         time.Time
	lastCheckpoint        time.Time
	calendarDay           string
	chartOpen, chartClose time.Time
	priorOpen, priorEnd   time.Time
	lastChart             *benchmarkChart
	selectionDay          string
	selected              []string
}

var errAlpacaForbidden = errors.New("Alpaca HTTP 403; check keys, feed entitlement and paper/live account setting")

func (a *alpaca) get(ctx context.Context, endpoint string, query url.Values, dest any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+"?"+query.Encode(), nil)
	if err != nil {
		return err
	}
	req.Header.Set("APCA-API-KEY-ID", a.cfg.keyID)
	req.Header.Set("APCA-API-SECRET-KEY", a.cfg.secret)
	resp, err := a.client.Do(req)
	if err != nil {
		return errors.New("Alpaca request failed; check connectivity or timeout")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		switch resp.StatusCode {
		case 403:
			return errAlpacaForbidden
		case 401:
			return fmt.Errorf("Alpaca HTTP %d; check keys, feed entitlement and paper/live account setting", resp.StatusCode)
		case 429:
			return errors.New("Alpaca HTTP 429; rate limit reached")
		}
		return fmt.Errorf("Alpaca HTTP %d", resp.StatusCode)
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 32<<20)).Decode(dest); err != nil {
		return errors.New("invalid or incomplete Alpaca response")
	}
	return nil
}

func (a *alpaca) snapshots(ctx context.Context, symbols []string, result map[string]stock) error {
	// A bounded query string also works through ordinary HTTP proxies.
	return a.snapshotsFrom(ctx, symbols, result, a.cfg.feed)
}
func (a *alpaca) snapshotsFrom(ctx context.Context, symbols []string, result map[string]stock, feed string) error {
	const batch = 100
	for start := 0; start < len(symbols); start += batch {
		chunk := symbols[start:min(start+batch, len(symbols))]
		var page map[string]stock
		if err := a.get(ctx, a.dataURL+"/v2/stocks/snapshots", url.Values{"symbols": {strings.Join(chunk, ",")}, "feed": {feed}}, &page); err != nil {
			return err
		}
		for sym, s := range page {
			result[sym] = s
		}
	}
	return nil
}

type asset struct {
	Symbol, Name, Exchange string
	Tradable               bool
}

func listedStock(a asset) bool {
	if !a.Tradable || !symbolPattern.MatchString(a.Symbol) {
		return false
	}
	switch a.Exchange {
	case "NASDAQ", "NYSE", "AMEX":
	default:
		return false
	}
	name := " " + strings.ToLower(a.Name) + " "
	for _, exclude := range []string{"preferred", "warrant", " etf ", "exchange traded", "exchange-traded", " units", " rights", " notes due", "closed-end", " fund "} {
		if strings.Contains(name, exclude) {
			return false
		}
	}
	for _, include := range []string{"common stock", "common shares", "ordinary share", "american deposit", "shares of beneficial interest"} {
		if strings.Contains(name, include) {
			return true
		}
	}
	return false
}

func (a *alpaca) candidates(ctx context.Context) ([]string, error) {
	var assets []asset
	if err := a.get(ctx, a.accountURL+"/v2/assets", url.Values{"status": {"active"}, "asset_class": {"us_equity"}}, &assets); err != nil {
		return nil, err
	}
	var symbols []string
	seen := make(map[string]bool)
	for _, asset := range assets {
		if listedStock(asset) && !seen[asset.Symbol] {
			symbols = append(symbols, asset.Symbol)
			seen[asset.Symbol] = true
		}
	}
	if len(symbols) == 0 {
		return nil, errors.New("asset directory returned no eligible listed stocks")
	}
	return symbols, nil
}

func mostLiquid(symbols []string, stocks map[string]stock, prev string, limit int) []string {
	type ranked struct {
		symbol  string
		dollars float64
	}
	list := make([]ranked, 0, len(symbols))
	for _, sym := range symbols {
		b := stocks[sym].barOn(prev)
		if b.VWAP > 0 && b.Volume > 0 {
			list = append(list, ranked{sym, b.VWAP * float64(b.Volume)})
		}
	}
	sort.Slice(list, func(i, j int) bool {
		if list[i].dollars == list[j].dollars {
			return list[i].symbol < list[j].symbol
		}
		return list[i].dollars > list[j].dollars
	})
	top := list[:min(len(list), limit)]
	out := make([]string, 0, len(top))
	for _, v := range top {
		out = append(out, v.symbol)
	}
	return out
}

func calculateBreadth(stocks map[string]stock, symbols []string, session sessionInfo, prev string) breadth {
	b := breadth{Session: session.TradeDate, UniverseSize: len(symbols)}
	if session.Start == nil || session.End == nil {
		return b
	}
	var newest time.Time
	for _, sym := range symbols {
		s := stocks[sym]
		price, t := s.price()
		if price <= 0 || t.IsZero() {
			continue
		}
		if t.Before(*session.Start) {
			b.awaitingPrint++
			continue
		}
		if !t.Before(*session.End) {
			continue
		}
		previous := s.barOn(prev)
		today := s.barOn(session.TradeDate)
		if previous.Close > 0 {
			b.ComparedToClose++
			switch {
			case price > previous.Close:
				b.Advancing++
			case price < previous.Close:
				b.Declining++
			default:
				b.Unchanged++
			}
		}
		if today.VWAP > 0 && today.Volume > 0 {
			b.ComparedToVWAP++
			if price > today.VWAP {
				b.AboveVWAP++
			}
		}
		if (previous.Close > 0 || today.VWAP > 0 && today.Volume > 0) && t.After(newest) {
			newest = t
		}
	}
	if !newest.IsZero() {
		b.AsOf = &newest
	}
	if b.ComparedToVWAP > 0 {
		pct := 100 * float64(b.AboveVWAP) / float64(b.ComparedToVWAP)
		b.AboveVWAPPct = &pct
	}
	return b
}

func (a *alpaca) breadth(ctx context.Context, stocks map[string]stock, session sessionInfo, prev string) (breadth, error) {
	day := session.TradeDate
	if prev == "" || day == "" {
		return breadth{}, errors.New("waiting for SPY session and prior close")
	}
	symbols := a.cfg.universe
	reselect := symbols == nil && a.selectionDay != day
	if symbols == nil {
		symbols = a.selected
	}
	if reselect {
		var err error
		symbols, err = a.candidates(ctx)
		if err != nil {
			return breadth{}, err
		}
	}
	var missing []string
	for _, sym := range symbols {
		if _, ok := stocks[sym]; !ok {
			missing = append(missing, sym)
		}
	}
	if err := a.snapshots(ctx, missing, stocks); err != nil {
		return breadth{}, err
	}
	if reselect {
		symbols = mostLiquid(symbols, stocks, prev, a.cfg.limit)
		if len(symbols) == 0 {
			return breadth{}, errors.New("no stocks have comparable prior-session dollar volume")
		}
		a.selected, a.selectionDay = symbols, day
	}
	return calculateBreadth(stocks, symbols, session, prev), nil
}

func (a *alpaca) run(ctx context.Context, m *market) {
	a.restore(m)
	if a.cfg.keyID == "" || a.cfg.secret == "" {
		m.status("alpaca", "unconfigured", "set APCA_API_KEY_ID and APCA_API_SECRET_KEY in .env")
		for _, source := range []string{"breadth", "charts", "sectors"} {
			m.status(source, "unconfigured", "Alpaca credentials required")
		}
		return
	}
	for ctx.Err() == nil {
		now := time.Now()
		a.pollAt(ctx, m, now)
		delay := a.cfg.refresh
		session := a.schedule.session(time.Now(), a.cfg)
		if session.Phase == "closed" {
			delay = 5 * time.Minute
		}
		if session.End != nil && time.Until(*session.End) > 0 {
			delay = min(delay, time.Until(*session.End))
		}
		if !pause(ctx, delay) {
			return
		}
	}
}
