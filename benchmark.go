package main

import (
	"context"
	"errors"
	"net/url"
	"slices"
	"strings"
	"time"
)

// The Select Sector SPDRs track the eleven S&P 500 sectors.
var sectors = []struct{ symbol, name string }{
	{"XLC", "Communication services"}, {"XLY", "Consumer discretionary"}, {"XLP", "Consumer staples"},
	{"XLE", "Energy"}, {"XLF", "Financials"}, {"XLV", "Health care"}, {"XLI", "Industrials"},
	{"XLB", "Materials"}, {"XLRE", "Real estate"}, {"XLK", "Technology"}, {"XLU", "Utilities"},
}

func sectorSymbols() []string {
	symbols := make([]string, 0, len(sectors))
	for _, s := range sectors {
		symbols = append(symbols, s.symbol)
	}
	return symbols
}

func monitoredEquities(equities []string) []string {
	watch := slices.Clone(equities)
	for _, s := range append(sectorSymbols(), "SPY", "QQQ", "UUP", "GLD", "USO", "ONEQ") {
		if !slices.Contains(watch, s) {
			watch = append(watch, s)
		}
	}
	return watch
}

// Closes are indexed by minutes since Start. A nil slot is a missing bar.
// End is the scheduled session close and Through is the end of the last requested minute.
type priorSession struct {
	Start  time.Time             `json:"start"`
	End    time.Time             `json:"end"`
	Closes map[string][]*float64 `json:"closes"`
}

type benchmarkChart struct {
	Bases   map[string]float64    `json:"previous_closes,omitempty"`
	Prior   *priorSession         `json:"prior,omitempty"`
	Start   time.Time             `json:"start"`
	End     time.Time             `json:"end"`
	Through time.Time             `json:"through"`
	Closes  map[string][]*float64 `json:"closes"`
}

func (a *alpaca) loadSession(ctx context.Context, day string) error {
	if a.calendarDay == day {
		return nil
	}
	date, err := time.Parse(time.DateOnly, day)
	if err != nil {
		return err
	}
	var cal []struct{ Date, Open, Close string }
	if err := a.get(ctx, a.accountURL+"/v2/calendar", url.Values{"start": {date.AddDate(0, 0, -14).Format(time.DateOnly)}, "end": {day}}, &cal); err != nil {
		return err
	}
	var open, closeAt, priorOpen, priorEnd time.Time
	for _, entry := range cal {
		o, err := time.ParseInLocation("2006-01-02 15:04", entry.Date+" "+entry.Open, marketZone)
		if err != nil {
			return errors.New("invalid market open")
		}
		c, err := time.ParseInLocation("2006-01-02 15:04", entry.Date+" "+entry.Close, marketZone)
		if err != nil || !c.After(o) {
			return errors.New("invalid market close")
		}
		if entry.Date == day {
			open, closeAt = o.UTC(), c.UTC()
		} else if entry.Date < day && o.After(priorOpen) {
			priorOpen, priorEnd = o.UTC(), c.UTC()
		}
	}
	a.calendarDay, a.chartOpen, a.chartClose = day, open, closeAt
	a.priorOpen, a.priorEnd = priorOpen, priorEnd
	return nil
}

func minuteSlots(symbols []string, from, to time.Time) map[string][]*float64 {
	result := make(map[string][]*float64, len(symbols))
	for _, sym := range symbols {
		result[sym] = make([]*float64, int(to.Sub(from)/time.Minute))
	}
	return result
}

func (a *alpaca) minuteHistory(ctx context.Context, symbols []string, through time.Time) (*benchmarkChart, error) {
	chart := &benchmarkChart{Start: a.chartOpen, End: a.chartClose, Through: through, Closes: minuteSlots(symbols, a.chartOpen, through)}
	start := chart.Start
	if prev := a.lastChart; prev != nil && prev.Start.Equal(start) {
		chart.Prior = prev.Prior
		for _, sym := range symbols {
			copy(chart.Closes[sym], prev.Closes[sym])
		}
		// Re-read a small overlap for late prints without reloading the whole day.
		if overlap := prev.Through.Add(-2 * time.Minute); overlap.After(start) {
			start = overlap
		}
	}
	if chart.Prior == nil && !a.priorOpen.IsZero() {
		prior := &priorSession{Start: a.priorOpen, End: a.priorEnd, Closes: minuteSlots(symbols, a.priorOpen, a.priorEnd)}
		if err := a.readBars(ctx, symbols, prior.Start, prior.Start, prior.End, prior.Closes); err != nil {
			return nil, err
		}
		chart.Prior = prior
	}
	if through.After(start) {
		if err := a.readBars(ctx, symbols, chart.Start, start, through, chart.Closes); err != nil {
			return nil, err
		}
	}
	return chart, nil
}

func (a *alpaca) readBars(ctx context.Context, symbols []string, open, start, through time.Time, closes map[string][]*float64) error {
	query := url.Values{"symbols": {strings.Join(symbols, ",")}, "timeframe": {"1Min"}, "start": {start.Format(time.RFC3339)},
		"end": {through.Add(-time.Nanosecond).Format(time.RFC3339Nano)}, "limit": {"10000"}, "feed": {a.cfg.feed}, "adjustment": {"raw"}, "sort": {"asc"}}
	seen := make(map[string]bool)
	for {
		var page struct {
			Bars map[string][]bar `json:"bars"`
			Next string           `json:"next_page_token"`
		}
		if err := a.get(ctx, a.dataURL+"/v2/stocks/bars", query, &page); err != nil {
			return err
		}
		for sym, bars := range page.Bars {
			slots, ok := closes[sym]
			if !ok {
				continue
			}
			for _, b := range bars {
				if b.Close <= 0 || b.Time.Before(start) || !b.Time.Before(through) {
					continue
				}
				i := int(b.Time.Sub(open) / time.Minute)
				closePrice := b.Close
				slots[i] = &closePrice
			}
		}
		if page.Next == "" {
			return nil
		}
		if seen[page.Next] {
			return errors.New("repeated Alpaca chart page token")
		}
		seen[page.Next] = true
		query.Set("page_token", page.Next)
	}
}

func (a *alpaca) updateChart(ctx context.Context, m *market, spy stock) {
	_, at := spy.price()
	if at.IsZero() {
		m.status("charts", "partial", "waiting for SPY market time")
		return
	}
	through := at.UTC().Truncate(time.Minute)
	if minuteEnd := spy.Minute.Time.Add(time.Minute).UTC(); spy.Minute.Close > 0 && minuteEnd.After(through) && !minuteEnd.After(time.Now()) {
		through = minuteEnd
	}
	a.updateHistoryTo(ctx, m, at, through)
}

func (a *alpaca) updateHistoryTo(ctx context.Context, m *market, at, through time.Time) {
	day := marketDate(at)
	if last := a.lastChart; last != nil && marketDate(last.Start) != day {
		a.lastChart = nil
		m.setChart(nil)
	}
	if err := a.loadSession(ctx, day); err != nil {
		m.status("charts", "error", err.Error())
		return
	}
	if a.chartOpen.IsZero() {
		m.status("charts", "partial", "no regular session on this date")
		return
	}
	// A trade late in the final minute can be the last timestamp for the day.
	// After the bell, include that minute even without an extended-hours trade.
	if !at.Before(a.chartClose.Add(-time.Minute)) && !time.Now().Before(a.chartClose) {
		through = a.chartClose
	}
	if through.Before(a.chartOpen) {
		through = a.chartOpen
	}
	if through.After(a.chartClose) {
		through = a.chartClose
	}
	if last := a.lastChart; last != nil && !through.After(last.Through) {
		// Retry the closing minute until Alpaca makes its final bar available.
		if !through.Equal(a.chartClose) || time.Now().After(a.chartClose.Add(3*time.Minute)) || hasClosingBars(last) {
			m.chartStatus(last)
			return
		}
	}
	symbols := a.cfg.equities[:min(4, len(a.cfg.equities))]
	chart, err := a.minuteHistory(ctx, symbols, through)
	if err != nil {
		m.status("charts", "error", err.Error())
		return
	}
	chart.Bases = make(map[string]float64)
	for _, sym := range symbols {
		if b := a.dayStocks[sym].barOn(marketDate(a.priorOpen)); b.Close > 0 {
			chart.Bases[sym] = b.Close
		}
	}
	a.lastChart = chart
	m.setChart(chart)
	m.chartStatus(chart)
}

func (m *market) chartStatus(chart *benchmarkChart) {
	for sym, current := range chart.Closes {
		if len(current) > 0 && !slices.ContainsFunc(current, func(v *float64) bool { return v != nil }) {
			m.status("charts", "partial", "waiting for benchmark minute bars")
			return
		}
		if chart.Prior == nil || !slices.ContainsFunc(chart.Prior.Closes[sym], func(v *float64) bool { return v != nil }) {
			m.status("charts", "partial", "previous session bars unavailable")
			return
		}
	}
	m.status("charts", "ok", "")
}

func hasClosingBars(chart *benchmarkChart) bool {
	for _, slots := range chart.Closes {
		if len(slots) == 0 || slots[len(slots)-1] == nil {
			return false
		}
	}
	return true
}

func (m *market) setChart(chart *benchmarkChart) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.chart = chart
}
