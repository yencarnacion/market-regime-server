package main

import (
	"context"
	"errors"
	"log"
	"math"
	"net/url"
	"slices"
	"strings"
	"time"
)

const historyStep = 5 * time.Minute

func (h *historyBook) needsBars(t historyTarget, cutoff time.Time) bool {
	h.mu.RLock()
	defer h.mu.RUnlock()
	for _, d := range h.data.Sessions {
		if d.Date != t.Date || !cutoff.After(d.Through) {
			continue
		}
		// At the close retain the full set of provider bars even for an uninterrupted live day.
		if cutoff.Equal(d.Close) {
			return true
		}
		covered := make(map[int]bool, len(d.Observed))
		for _, f := range d.Observed {
			if f.Breadth != nil && f.Breadth.AsOf != nil {
				covered[int(f.Breadth.AsOf.Sub(d.Open)/time.Minute)] = true
			}
		}
		start := d.Open
		if d.Through.After(start) {
			start = d.Through
		}
		for at := start; at.Before(cutoff); at = at.Add(time.Minute) {
			if !covered[int(at.Sub(d.Open)/time.Minute)] {
				return true
			}
		}
	}
	return false
}
func (h *historyBook) mergeBars(t historyTarget, cutoff time.Time, rows []historyFrame) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for i := range h.data.Sessions {
		d := &h.data.Sessions[i]
		if d.Open.Equal(t.Open) && d.Close.Equal(t.Close) && cutoff.After(d.Through) {
			d.Estimates, d.Through = rows, cutoff
			h.changed()
			return
		}
	}
}
func (a *alpaca) backfillHistory(ctx context.Context, m *market) {
	if a.cfg.keyID == "" || a.cfg.secret == "" {
		return
	}
	for ctx.Err() == nil {
		now := time.Now().UTC()
		targets := m.archiveTargets(now)
		m.history.prepare(targets)
		for i := len(targets) - 1; i >= 0 && ctx.Err() == nil; i-- {
			t := targets[i]
			cutoff := now.Truncate(historyStep)
			if cutoff.After(t.Close) {
				cutoff = t.Close
			}
			if t.prev == "" || !cutoff.After(t.Open) || !m.history.needsBars(t, cutoff) {
				continue
			}
			rows, err := a.reconstruct(ctx, t, cutoff, m.watch)
			if err != nil {
				if ctx.Err() == nil {
					log.Printf("history backfill %s: %v", t.Date, err)
				}
				continue
			}
			m.history.mergeBars(t, cutoff, rows)
		}
		delay := time.Minute
		if len(targets) == 0 {
			delay = 2 * time.Second
		}
		if !pause(ctx, delay) {
			return
		}
	}
}

// Process one bounded batch at a time, including every provider pagination token.
func (a *alpaca) historyBars(ctx context.Context, symbols []string, q url.Values, consume func(string, []bar)) error {
	for off := 0; off < len(symbols); off += 100 {
		q.Set("symbols", strings.Join(symbols[off:min(off+100, len(symbols))], ","))
		q.Del("page_token")
		seen := map[string]bool{}
		for {
			var page struct {
				Bars map[string][]bar `json:"bars"`
				Next string           `json:"next_page_token"`
			}
			if err := a.get(ctx, a.dataURL+"/v2/stocks/bars", q, &page); err != nil {
				return err
			}
			for sym, rows := range page.Bars {
				consume(sym, rows)
			}
			if page.Next == "" {
				break
			}
			if seen[page.Next] {
				return errors.New("repeated historical bars cursor")
			}
			seen[page.Next] = true
			q.Set("page_token", page.Next)
		}
	}
	return nil
}

func (a *alpaca) reconstruct(ctx context.Context, t historyTarget, cutoff time.Time, watch []string) ([]historyFrame, error) {
	candidates := a.cfg.universe
	if candidates == nil {
		var err error
		candidates, err = a.candidates(ctx)
		if err != nil {
			return nil, err
		}
	}
	q := url.Values{"timeframe": {"1Day"}, "start": {t.prev}, "end": {t.prev + "T23:59:59Z"}, "asof": {t.Date}, "feed": {a.cfg.feed}, "adjustment": {"raw"}, "limit": {"10000"}}
	stocks := make(map[string]stock, len(candidates))
	err := a.historyBars(ctx, candidates, q, func(sym string, rows []bar) {
		for _, b := range rows {
			if marketDate(b.Time) == t.prev {
				stocks[sym] = stock{Previous: b}
			}
		}
	})
	if err != nil {
		return nil, err
	}
	members := candidates
	mode := "configured_symbols"
	if a.cfg.universe == nil {
		members = mostLiquid(candidates, stocks, t.prev, a.cfg.limit)
		mode = "liquid_listed_stocks"
	}
	if len(members) == 0 || len(stocks) == 0 {
		return nil, errors.New("missing historical prior-session bars")
	}
	universe := make(map[string]bool, len(members))
	for _, sym := range members {
		universe[sym] = true
	}
	watched := make(map[string]bool, len(watch))
	symbols := slices.Clone(members)
	for _, sym := range watch {
		watched[sym] = true
		if !universe[sym] {
			symbols = append(symbols, sym)
		}
	}
	rows := make([]historyFrame, int(cutoff.Sub(t.Open)/historyStep))
	for i := range rows {
		at := t.Open.Add(time.Duration(i+1) * historyStep)
		rows[i] = historyFrame{At: at, Prices: make(map[string]quote), Bars: make(map[string]bar), Breadth: &breadth{AsOf: &at, Session: t.Date, Universe: mode, UniverseSize: len(members), State: "estimated"}}
	}
	q.Set("timeframe", "5Min")
	q.Set("start", t.Open.Format(time.RFC3339))
	q.Set("end", cutoff.Add(-time.Nanosecond).Format(time.RFC3339Nano))
	// A symbol can straddle response pages. Accumulate its bars before computing
	// cumulative VWAP and carrying the most recent core price forward within the day.
	for off := 0; off < len(symbols); off += 100 {
		buff := make(map[string][]bar)
		err = a.historyBars(ctx, symbols[off:min(off+100, len(symbols))], q, func(sym string, b []bar) { buff[sym] = append(buff[sym], b...) })
		if err != nil {
			return nil, err
		}
		for sym, bars := range buff {
			slots := make([]bar, len(rows))
			for _, b := range bars {
				if !b.Time.Before(t.Open) && b.Time.Before(cutoff) && b.Close > 0 && b.VWAP > 0 && b.Volume > 0 {
					slots[int(b.Time.Sub(t.Open)/historyStep)] = b
				}
			}
			base := stocks[sym].Previous.Close
			var price, pv, vol float64
			for i, b := range slots {
				f := &rows[i]
				if b.Volume > 0 {
					price = b.Close
					pv += b.VWAP * float64(b.Volume)
					vol += float64(b.Volume)
					if watched[sym] {
						value, at := price, f.At
						f.Bars[sym] = b
						f.Prices[sym] = quote{Symbol: sym, Value: &value, AsOf: &at, State: "bar_close"}
					}
				}
				if !universe[sym] || vol == 0 {
					continue
				}
				br := f.Breadth
				if base > 0 {
					br.ComparedToClose++
					switch {
					case price > base:
						br.Advancing++
					case price < base:
						br.Declining++
					default:
						br.Unchanged++
					}
				}
				br.ComparedToVWAP++
				if price-pv/vol > math.Max(1, price)*1e-12 {
					br.AboveVWAP++
				}
			}
		}
	}
	hasData := false
	for i := range rows {
		b := rows[i].Breadth
		if b.ComparedToVWAP > 0 {
			pct := 100 * float64(b.AboveVWAP) / float64(b.ComparedToVWAP)
			b.AboveVWAPPct = &pct
			hasData = true
		} else {
			rows[i].Breadth = nil
		}
	}
	if !hasData {
		return nil, errors.New("no comparable intraday bars")
	}
	return rows, nil
}
