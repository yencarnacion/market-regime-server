package main

import (
	"context"
	"errors"
	"log"
	"net/url"
	"slices"
	"strings"
	"time"
)

type closeReview struct {
	Date    string             `json:"date"`
	Close   time.Time          `json:"close"`
	Prices  map[string]float64 `json:"prices,omitempty"`
	SPY     *float64           `json:"spy_pct,omitempty"`
	QQQ     *float64           `json:"qqq_pct,omitempty"`
	Regime  *assessment        `json:"regime,omitempty"`
	Breadth *breadth           `json:"breadth,omitempty"`
}

func (a *alpaca) updateReview(ctx context.Context, m *market, s sessionInfo, stocks map[string]stock, now time.Time) {
	if s.LastClose == nil {
		return
	}
	day := marketDate(*s.LastClose)
	prev := ""
	for _, d := range a.schedule.Days {
		if d.Date < day {
			prev = d.Date
		}
	}
	change := func(sym string) *float64 {
		x := stocks[sym]
		value, base := x.barOn(day).Close, x.barOn(prev).Close
		if value <= 0 || base <= 0 {
			return nil
		}
		pct := 100 * (value/base - 1)
		return &pct
	}
	r := closeReview{Date: day, Close: *s.LastClose, SPY: change("SPY"), QQQ: change("QQQ")}
	// The daily close includes eligible closing-auction prints that can arrive
	// after the last regular minute bar has ended.
	benchmarks := a.cfg.equities[:min(4, len(a.cfg.equities))]
	r.Prices = make(map[string]float64, len(benchmarks))
	for _, sym := range benchmarks {
		if price := stocks[sym].barOn(day).Close; price > 0 {
			r.Prices[sym] = price
		}
	}
	// A premarket restart can get only one completed daily bar in snapshots.
	// Fill both closing comparisons from daily history, including holidays.
	m.mu.RLock()
	old := m.review
	m.mu.RUnlock()
	if old != nil && old.Date == day {
		for _, sym := range benchmarks {
			if _, ok := r.Prices[sym]; !ok && old.Prices[sym] > 0 {
				r.Prices[sym] = old.Prices[sym]
			}
		}
		if r.SPY == nil {
			r.SPY = old.SPY
		}
		if r.QQQ == nil {
			r.QQQ = old.QQQ
		}
		r.Regime, r.Breadth = old.Regime, old.Breadth
	}
	needs := r.SPY == nil || r.QQQ == nil || len(r.Prices) < len(benchmarks)
	if needs && prev != "" && now.Sub(a.reviewAttempt) >= 5*time.Minute {
		a.reviewAttempt = now
		var page struct {
			Bars map[string][]bar `json:"bars"`
		}
		symbols := slices.Clone(benchmarks)
		for _, sym := range []string{"SPY", "QQQ"} {
			if !slices.Contains(symbols, sym) {
				symbols = append(symbols, sym)
			}
		}
		q := url.Values{"symbols": {strings.Join(symbols, ",")}, "timeframe": {"1Day"}, "start": {prev}, "end": {day + "T23:59:59Z"}, "feed": {a.cfg.feed}, "adjustment": {"raw"}, "limit": {"100"}}
		if err := a.get(ctx, a.dataURL+"/v2/stocks/bars", q, &page); err == nil {
			for _, sym := range symbols {
				var close, base float64
				for _, b := range page.Bars[sym] {
					switch marketDate(b.Time) {
					case day:
						close = b.Close
					case prev:
						base = b.Close
					}
				}
				if close > 0 && slices.Contains(benchmarks, sym) {
					r.Prices[sym] = close
				}
				if close > 0 && base > 0 {
					pct := 100 * (close - base) / base
					if sym == "SPY" {
						r.SPY = &pct
					} else if sym == "QQQ" {
						r.QQQ = &pct
					}
				}
			}
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.lastRegular != nil && m.lastRegular.Date == day {
		r.Regime = m.lastRegular.Regime
		r.Breadth = m.lastRegular.Breadth
	}
	m.review = &r
}

func (a *alpaca) sessionChart(ctx context.Context, m *market, s sessionInfo, spy stock) {
	if s.Phase != "regular" && s.LastClose != nil {
		a.updateHistoryTo(ctx, m, *s.LastClose, *s.LastClose)
		return
	}
	a.updateChart(ctx, m, spy)
}

func chooseOvernight(s sessionInfo, c config, stocks map[string]stock, now time.Time) sessionInfo {
	if c.nightFeed != "auto" || c.feed != "sip" || s.Phase != "overnight" || s.Venue != "overnight" || s.Start == nil {
		return s
	}
	exchangeOpen := easternHour(*s.Start, 0, 21)
	fresh := func(at time.Time) bool {
		return !at.Before(exchangeOpen) && !at.After(now) && now.Sub(at) <= 2*time.Minute
	}
	for _, sym := range []string{"SPY", "QQQ"} {
		x := stocks[sym]
		price, at := x.price()
		if !(price > 0 && fresh(at)) && !(x.Quote.twoSided() && fresh(x.Quote.Time)) {
			return s
		}
	}
	s.Feed = "sip"
	s.Start = &exchangeOpen
	return s
}

func (a *alpaca) snapshotFailure(m *market, s sessionInfo, now time.Time, err error) {
	r := waiting(s.Phase, "Equity feed unavailable; waiting for fresh observations.")
	a.alerts.update(r, s, now)
	m.mu.Lock()
	m.regime = r
	m.announcement = nil
	m.mu.Unlock()
	for _, src := range []string{"alpaca", "sectors", "regime"} {
		m.status(src, "error", err.Error())
	}
	if s.Phase == "regular" {
		m.status("breadth", "error", "waiting for Alpaca snapshots")
	} else {
		m.status("breadth", "closed", "regular-session breadth")
	}
}

func equityQuote(sym string, price float64, at time.Time, regular stock, s sessionInfo, day, prev string, now time.Time) quote {
	q := quote{Symbol: sym, Value: &price, AsOf: &at, Feed: s.Feed}
	comparable := marketDate(at) == day
	if s.Phase == "overnight" {
		comparable = s.Start != nil && !at.Before(*s.Start) && !at.After(now)
	}
	if base := regular.barOn(prev).Close; base > 0 && comparable {
		pct := 100 * (price - base) / base
		q.PreviousClose = &base
		q.ChangePct = &pct
	}
	if s.Start != nil && !at.Before(*s.Start) {
		q.PhaseChangePct = q.ChangePct
		if s.Phase == "afterhours" {
			q.PhaseChangePct = nil
			if base := regular.barOn(day).Close; base > 0 {
				pct := 100 * (price - base) / base
				q.PhaseChangePct = &pct
			}
		}
	}
	if s.Start != nil && s.Phase != "closed" && at.Before(*s.Start) {
		q.State = "stale"
	}
	return q
}

func (a *alpaca) pollAt(ctx context.Context, m *market, now time.Time) {
	started := time.Now()
	refreshed := a.schedule.Fetched != marketDate(now)
	if err := a.refreshCalendar(ctx, m, now); err != nil {
		m.status("calendar", "error", err.Error())
	} else {
		m.status("calendar", "ok", "")
	}
	s := a.schedule.session(now, a.cfg)
	// Collect the regular feed separately for prior closes and the regular-session chart.
	regular := make(map[string]stock)
	if err := a.snapshots(ctx, m.watch, regular); err != nil {
		if s.Phase != "overnight" || s.Feed == a.cfg.feed {
			a.snapshotFailure(m, s, now, err)
			return
		}
		// An independently entitled overnight feed can still provide the current tape.
		regular = a.dayStocks
	} else {
		a.dayStocks = regular
		s = chooseOvernight(s, a.cfg, regular, now.Add(time.Since(started)))
	}
	a.updateReview(ctx, m, s, regular, now)
	stocks := regular
	if s.Phase == "overnight" && s.Feed != a.cfg.feed {
		stocks = make(map[string]stock)
		autoATS := a.cfg.nightFeed == "auto" && s.Feed == "boats"
		if autoATS && a.boatsDeniedDate == s.TradeDate {
			s.Feed = "overnight"
		}
		err := a.snapshotsFrom(ctx, m.watch, stocks, s.Feed)
		if autoATS && s.Feed == "boats" && errors.Is(err, errAlpacaForbidden) {
			a.boatsDeniedDate = s.TradeDate
			s.Feed = "overnight"
			stocks = make(map[string]stock)
			err = a.snapshotsFrom(ctx, m.watch, stocks, s.Feed)
		}
		if err != nil {
			a.snapshotFailure(m, s, now, err)
			a.sessionChart(ctx, m, s, regular["SPY"])
			return
		}
	}
	day, prev := sessionDates(regular["SPY"])
	if s.TradeDate != "" && s.Phase != "closed" {
		day = s.TradeDate
		for _, d := range a.schedule.Days {
			if d.Date < day {
				prev = d.Date
			}
		}
	}
	quotes := make(map[string]quote)
	observedAt := now.Add(time.Since(started))
	for _, sym := range m.watch {
		price, at := stocks[sym].price()
		if price <= 0 || at.IsZero() {
			continue
		}
		quotes[sym] = equityQuote(sym, price, at, regular[sym], s, day, prev, observedAt)
	}
	m.mu.Lock()
	m.observedSession = s
	m.seedLiveWatchLocked(s, day, prev, regular)
	for sym, x := range stocks {
		m.live.recordQuote(sym, x.Quote, observedAt)
	}
	m.setEquitiesLocked(quotes)
	m.mu.Unlock()
	for src, syms := range map[string][]string{"alpaca": a.cfg.equities, "sectors": sectorSymbols()} {
		st, detail := "ok", ""
		for _, sym := range syms {
			q, ok := quotes[sym]
			if s.Phase == "overnight" {
				book := stocks[sym].Quote
				inSession := func(at time.Time) bool {
					return !at.Before(*s.Start) && at.Before(*s.End) && !at.After(observedAt)
				}
				if !(ok && inSession(*q.AsOf)) && !(book.twoSided() && inSession(book.Time)) {
					st, detail = "partial", "some symbols await an overnight trade or two-sided quote"
					break
				}
			} else if !ok {
				st, detail = "partial", "some symbols have no observation"
				break
			}
		}
		m.status(src, st, detail)
	}
	a.sessionChart(ctx, m, s, regular["SPY"])
	if s.Phase == "regular" {
		b, err := a.breadth(ctx, regular, s, prev)
		if err != nil {
			m.status("breadth", "error", err.Error())
		} else {
			a.participation(m, &b, regular, s, now, prev)
			symbols := a.cfg.universe
			if symbols == nil {
				symbols = a.selected
			}
			m.seedLiveBreadth(symbols, regular)
			m.setBreadth(b)
		}
	} else {
		m.status("breadth", "closed", "regular-session breadth")
	}
	var r assessment
	if s.Phase == "closed" || s.Phase == "unknown" {
		r = evaluate(s, dashboard{}, phaseTape{}, now)
		m.status("regime", s.Phase, "")
	} else if err := a.updateTape(ctx, s, now); err != nil {
		r = waiting(s.Phase, "Phase bars unavailable or still forming.")
		m.status("regime", "partial", err.Error())
	} else {
		observedAt := now.Add(time.Since(started))
		r = evaluate(s, m.snapshot(observedAt), a.tape, observedAt)
		m.status("regime", "ok", "")
	}
	alert := a.alerts.update(r, s, now)
	m.mu.Lock()
	m.regime, m.announcement = r, alert
	m.phaseChart = a.tape.Chart
	m.live.tape = a.tape
	if s.Start != nil {
		m.phaseStart = *s.Start
	} else {
		m.phaseStart = time.Time{}
	}
	if s.Phase == "regular" && r.AsOf != nil {
		// Store the last observed regular reading; its own timestamp is shown on review.
		dayEnd := *s.End
		m.lastRegular = &closeReview{Date: day, Close: dayEnd, Regime: &r}
		savedBreadth := m.breadth
		m.lastRegular.Breadth = &savedBreadth
	}
	m.mu.Unlock()
	if refreshed || now.Sub(a.lastCheckpoint) >= time.Minute {
		if err := a.save(m); err != nil {
			log.Printf("session checkpoint: %v", err)
		} else {
			a.lastCheckpoint = now
		}
	}
}

func (a *alpaca) participation(m *market, b *breadth, stocks map[string]stock, s sessionInfo, now time.Time, prev string) {
	symbols := a.cfg.universe
	if symbols == nil {
		symbols = a.selected
	}
	if a.sampleDate != s.TradeDate {
		a.sampleDate = s.TradeDate
		a.lastSamples = map[string]quote{}
		m.mu.Lock()
		m.pulse = nil
		m.mu.Unlock()
	}
	p := pulsePoint{At: now.UTC()}
	for _, sym := range symbols {
		x := stocks[sym]
		v, at := x.price()
		baseline := x.barOn(prev).Close
		if v <= 0 || at.Before(*s.Start) || !at.Before(*s.End) || at.After(now) || now.Sub(at) > min(a.cfg.staleAfter, 2*time.Minute) {
			continue
		}
		if baseline > 0 {
			b.FreshCompared++
			if v > baseline {
				b.FreshAdvancing++
			}
		}
		old := a.lastSamples[sym]
		if old.AsOf != nil && at.After(*old.AsOf) && at.Sub(*old.AsOf) <= 2*time.Minute {
			p.Net += sign(v - *old.Value)
			p.Compared++
		}
		if old.AsOf == nil || at.After(*old.AsOf) {
			a.lastSamples[sym] = quote{Value: &v, AsOf: &at}
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if p.Compared > 0 {
		m.pulse = append(m.pulse, p)
	}
	for len(m.pulse) > 0 && now.Sub(m.pulse[0].At) > 15*time.Minute {
		m.pulse = m.pulse[1:]
	}
}
