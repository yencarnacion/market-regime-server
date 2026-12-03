package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"slices"
	"strings"
	"sync"
	"time"
)

// The large archive is fetched on demand; the live dashboard only carries a revision.
type historyFrame struct {
	At       time.Time        `json:"at"`
	Breadth  *breadth         `json:"breadth,omitempty"`
	Prices   map[string]quote `json:"prices,omitempty"`
	Bars     map[string]bar   `json:"bars,omitempty"`
	Indices  map[string]quote `json:"indices,omitempty"`
	Regime   *assessment      `json:"regime,omitempty"`
	Pressure *pulsePoint      `json:"price_pressure,omitempty"`
}
type historyDay struct {
	tradingDay
	Observed  []historyFrame `json:"observed,omitempty"`
	Estimates []historyFrame `json:"bar_estimates,omitempty"`
	Through   time.Time      `json:"bars_through"`
}
type historyData struct {
	Version  int          `json:"version"`
	Revision int64        `json:"revision"`
	Sessions []historyDay `json:"sessions"`
}
type historyBook struct {
	mu    sync.RWMutex
	data  historyData
	saved int64
}
type historyTarget struct {
	tradingDay
	prev string
}

func historyTargets(cal exchangeCalendar, now time.Time) []historyTarget {
	if today := marketDate(now); today < cal.From || today >= cal.Until {
		return nil
	}
	var targets []historyTarget
	for i, day := range cal.Days {
		if day.Open.After(now) {
			break
		}
		var prev string
		if i > 0 {
			prev = cal.Days[i-1].Date
		}
		targets = append(targets, historyTarget{day, prev})
	}
	if len(targets) > 2 {
		targets = targets[len(targets)-2:]
	}
	return targets
}

func (h *historyBook) revision() int64 {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.data.Revision
}
func (h *historyBook) changed() {
	h.data.Version = 1
	h.data.Revision = max(h.data.Revision+1, time.Now().UnixMilli())
}
func (h *historyBook) prepare(targets []historyTarget) {
	if len(targets) == 0 {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if days := h.data.Sessions; len(days) > 0 && targets[len(targets)-1].Open.Before(days[len(days)-1].Open) {
		return
	}
	var next []historyDay
	for _, t := range targets {
		day := historyDay{tradingDay: t.tradingDay}
		for _, existing := range h.data.Sessions {
			if existing.Open.Equal(t.Open) && existing.Close.Equal(t.Close) {
				day = existing
				break
			}
		}
		next = append(next, day)
	}
	if !slices.EqualFunc(next, h.data.Sessions, func(a, b historyDay) bool { return a.tradingDay == b.tradingDay }) {
		h.data.Sessions = next
		h.changed()
	}
}

func observedFrame(d dashboard) historyFrame {
	f := historyFrame{At: d.GeneratedAt, Prices: map[string]quote{}, Indices: map[string]quote{}}
	current := func(at *time.Time) bool {
		return at != nil && d.Session.Start != nil && !at.Before(*d.Session.Start) && !at.After(d.GeneratedAt)
	}
	add := func(dest map[string]quote, q quote) {
		if q.State == "current" && q.Value != nil && current(q.AsOf) {
			dest[q.Symbol] = q
		}
	}
	for _, q := range d.Equities {
		add(f.Prices, q)
	}
	for _, q := range d.Sectors {
		add(f.Prices, q.quote)
	}
	for _, q := range d.Macro {
		if q.Symbol == "TNX" {
			add(f.Indices, q)
		} else {
			add(f.Prices, q)
		}
	}
	add(f.Prices, d.SectorBenchmark)
	add(f.Prices, d.NasdaqETF)
	for _, q := range d.Indices {
		add(f.Indices, q)
	}
	if b := d.Breadth; b.State == "current" && b.Session == d.Session.TradeDate && current(b.AsOf) && (b.ComparedToClose > 0 || b.ComparedToVWAP > 0) {
		f.Breadth = &b
	}
	if current(d.Regime.AsOf) {
		f.Regime = &d.Regime
	}
	if n := len(d.Pulse); n > 0 && current(&d.Pulse[n-1].At) {
		f.Pressure = &d.Pulse[n-1]
	}
	return f
}
func (h *historyBook) record(d dashboard) {
	if d.Session.Phase != "regular" {
		return
	}
	f := observedFrame(d)
	if len(f.Prices)+len(f.Indices) == 0 && f.Breadth == nil && f.Regime == nil && f.Pressure == nil {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	for i := range h.data.Sessions {
		day := &h.data.Sessions[i]
		if day.Date != d.Session.TradeDate || f.At.Before(day.Open) || !f.At.Before(day.Close) {
			continue
		}
		rows := day.Observed
		if n := len(rows); n > 0 {
			if !f.At.After(rows[n-1].At) {
				return
			}
			if rows[n-1].At.Truncate(time.Minute).Equal(f.At.Truncate(time.Minute)) {
				rows = rows[:n-1]
			}
		}
		day.Observed = append(rows, f)
		h.changed()
	}
}

// Older releases checkpointed a single genuine breadth reading at the close.
func (h *historyBook) importClose(r *closeReview) {
	if r == nil || r.Breadth == nil || r.Breadth.AsOf == nil || r.Breadth.Session != r.Date {
		return
	}
	b := r.Breadth
	at := *b.AsOf
	if b.ComparedToClose == 0 && b.ComparedToVWAP == 0 {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	for i := range h.data.Sessions {
		d := &h.data.Sessions[i]
		if d.Date != r.Date || at.Before(d.Open) || at.After(d.Close) {
			continue
		}
		// The sampler's archive already contains its own closing observations.
		if len(d.Observed) != 0 {
			return
		}
		f := historyFrame{At: at, Breadth: b}
		if reg := r.Regime; reg != nil && reg.AsOf != nil && reg.Phase == "regular" && !reg.AsOf.Before(d.Open) && !reg.AsOf.After(d.Close) {
			f.Regime = reg
			if reg.AsOf.After(f.At) {
				f.At = *reg.AsOf
			}
		}
		d.Observed = []historyFrame{f}
		h.changed()
	}
}

func (m *market) archiveTargets(now time.Time) []historyTarget {
	m.mu.RLock()
	cal := m.calendar
	m.mu.RUnlock()
	return historyTargets(cal, now)
}
func (m *market) sampleHistory(ctx context.Context) {
	imported := false
	for ctx.Err() == nil {
		now := time.Now().UTC()
		targets := m.archiveTargets(now)
		m.history.prepare(targets)
		if !imported && len(targets) > 0 {
			m.mu.RLock()
			last, review := m.lastRegular, m.review
			m.mu.RUnlock()
			m.history.importClose(last)
			m.history.importClose(review)
			imported = true
		}
		if len(targets) > 0 && now.Before(targets[len(targets)-1].Close) {
			m.history.record(m.snapshot(now))
		}
		if err := m.history.save(m.cfg); err != nil {
			log.Printf("history checkpoint: %v", err)
		}
		delay := time.Until(now.Truncate(time.Minute).Add(time.Minute - time.Second))
		if delay <= 0 {
			delay += time.Minute
		}
		if len(targets) == 0 {
			delay = 2 * time.Second
		}
		if !pause(ctx, delay) {
			return
		}
	}
}

// JSON is marshalled while holding a read lock; HTTP writes and disk I/O never hold it.
func (h *historyBook) encode(breadthOnly bool) ([]byte, error) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	if !breadthOnly {
		return json.Marshal(h.data)
	}
	type series struct {
		tradingDay
		Observed  []*breadth `json:"observed"`
		Estimates []*breadth `json:"bar_estimates"`
	}
	days := make([]series, 0, len(h.data.Sessions))
	for _, day := range h.data.Sessions {
		s := series{tradingDay: day.tradingDay, Observed: []*breadth{}, Estimates: []*breadth{}}
		for _, f := range day.Observed {
			if f.Breadth != nil {
				s.Observed = append(s.Observed, f.Breadth)
			}
		}
		for _, f := range day.Estimates {
			if f.Breadth != nil {
				s.Estimates = append(s.Estimates, f.Breadth)
			}
		}
		days = append(days, s)
	}
	return json.Marshal(struct {
		Version  int      `json:"version"`
		Revision int64    `json:"revision"`
		Sessions []series `json:"sessions"`
	}{1, h.data.Revision, days})
}

func historyConfigKey(c config) string {
	u := slices.Clone(c.universe)
	slices.Sort(u)
	return fmt.Sprintf("%x", sha256.Sum256([]byte(fmt.Sprintf("%s/%d/%s/%s/%s", c.feed, c.limit, strings.Join(u, ","), strings.Join(c.equities, ","), strings.Join(c.indices, ",")))))
}

type historyFile struct {
	Key  string      `json:"key"`
	Data historyData `json:"data"`
}

func (h *historyBook) restore(c config) {
	h.data.Version = 1
	h.data.Sessions = []historyDay{}
	if c.statePath == "" {
		return
	}
	raw, err := os.ReadFile(c.statePath + ".history.json")
	if err != nil {
		if !os.IsNotExist(err) {
			log.Printf("history restore: %v", err)
		}
		return
	}
	var file historyFile
	if err = json.Unmarshal(raw, &file); err != nil {
		log.Printf("history restore: %v", err)
		return
	}
	if file.Key == historyConfigKey(c) && file.Data.Version == 1 && len(file.Data.Sessions) <= 2 {
		h.data = file.Data
		h.saved = h.data.Revision
	}
}
func (h *historyBook) save(c config) error {
	if c.statePath == "" {
		return nil
	}
	h.mu.RLock()
	rev := h.data.Revision
	if rev == h.saved {
		h.mu.RUnlock()
		return nil
	}
	data, err := json.Marshal(historyFile{historyConfigKey(c), h.data})
	h.mu.RUnlock()
	if err != nil {
		return err
	}
	if err = writeState(c.statePath+".history.json", data); err == nil {
		h.mu.Lock()
		h.saved = rev
		h.mu.Unlock()
	}
	return err
}
