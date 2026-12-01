package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"slices"
	"time"
)

// The chart uses the same regular equity sessions as SPY and QQQ. VIX ticks
// outside those hours still update the headline and clients' rapid-move alerts.
type vixSession struct {
	Start  time.Time  `json:"start"`
	End    time.Time  `json:"end"`
	Open   *float64   `json:"open,omitempty"`
	Closes []*float64 `json:"closes"`
}

type vixChart struct {
	Current vixSession  `json:"current"`
	Prior   *vixSession `json:"prior,omitempty"`
}

type vixMinute struct {
	first, last time.Time
	open, close float64
	sessionOpen bool
}
type vixBook struct {
	minutes   map[int64]vixMinute
	newestDay string
}

func (b *vixBook) add(first, last time.Time, open, close float64) {
	if b.minutes == nil {
		b.minutes = make(map[int64]vixMinute)
	}
	at := first.In(marketZone)
	minute := at.Hour()*60 + at.Minute()
	if minute < 570 || minute >= 960 {
		return
	}
	if day := marketDate(at); day > b.newestDay {
		b.newestDay = day
		cutoff := at.AddDate(0, 0, -16).Unix() / 60
		for k := range b.minutes {
			if k < cutoff {
				delete(b.minutes, k)
			}
		}
	}
	key := first.Unix() / 60
	bar, ok := b.minutes[key]
	if !ok || first.Before(bar.first) {
		bar.open, bar.first = open, first
	}
	if !ok || !last.Before(bar.last) {
		bar.close, bar.last = close, last
	}
	b.minutes[key] = bar
}

func (b *vixBook) session(start, end, now time.Time) vixSession {
	count := min(int(end.Sub(start)/time.Minute), int(now.Sub(start)/time.Minute)+1)
	if now.Before(start) {
		count = 0
	}
	s := vixSession{Start: start, End: end, Closes: make([]*float64, max(0, count))}
	for i := range s.Closes {
		if bar, ok := b.minutes[start.Unix()/60+int64(i)]; ok {
			if s.Open == nil && (i < 3 || bar.sessionOpen) {
				s.Open = &bar.open
			}
			s.Closes[i] = &bar.close
		}
	}
	return s
}

func (b *vixBook) addHistory(bars []vixMinute) {
	for i, archived := range bars {
		b.add(archived.first, archived.last, archived.open, archived.close)
		if i == 0 {
			key := archived.first.Unix() / 60
			bar := b.minutes[key]
			bar.open, bar.sessionOpen = archived.open, true
			b.minutes[key] = bar
		}
	}
}

// Historical minute bars fill the previous session beyond the live gateway's
// replay window. Read only completed sessions, once each per process.
func (d *databento) backfillVIX(ctx context.Context, client *http.Client, m *market) {
	if len(d.key) != 32 {
		return
	}
	var complete []time.Time
	for ctx.Err() == nil {
		m.mu.RLock()
		chart := m.chart
		m.mu.RUnlock()
		delay := 5 * time.Second
		if chart != nil {
			delay = time.Minute
			spans := [][2]time.Time{{chart.Start, chart.End}}
			if chart.Prior != nil {
				spans = append(spans, [2]time.Time{chart.Prior.Start, chart.Prior.End})
			}
			var err error
			for _, s := range spans {
				if time.Now().Before(s[1]) || slices.Contains(complete, s[0]) {
					continue
				}
				bars, loadErr := d.historyVIX(ctx, client, "https://hist.databento.com/v0/timeseries.get_range", s[0], s[1])
				if loadErr != nil {
					err = loadErr
					continue
				}
				m.mu.Lock()
				m.vixBook.addHistory(bars)
				m.mu.Unlock()
				complete = append(complete, s[0])
				if len(complete) > 8 {
					complete = complete[1:]
				}
			}
			if err != nil {
				m.status("vix_history", "partial", err.Error())
				delay = 5 * time.Minute
			} else {
				m.status("vix_history", "ok", "")
			}
		}
		if !pause(ctx, delay) {
			return
		}
	}
}

func (d *databento) historyVIX(ctx context.Context, client *http.Client, endpoint string, start, end time.Time) ([]vixMinute, error) {
	query := url.Values{"dataset": {indexDataset}, "symbols": {"VIX"}, "schema": {"ohlcv-1m"}, "start": {start.Format(time.RFC3339)}, "end": {end.Format(time.RFC3339)}, "encoding": {"json"}, "pretty_px": {"false"}, "pretty_ts": {"false"}}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+"?"+query.Encode(), nil)
	if err != nil {
		return nil, err
	}
	req.SetBasicAuth(d.key, "")
	res, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("VIX history connection failed")
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("Databento VIX history returned HTTP %d", res.StatusCode)
	}
	dec := json.NewDecoder(res.Body)
	var bars []vixMinute
	for {
		var row struct {
			Header struct {
				Timestamp json.Number `json:"ts_event"`
			} `json:"hd"`
			Open, Close json.Number
		}
		err := dec.Decode(&row)
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("invalid Databento VIX history")
		}
		ts, e1 := row.Header.Timestamp.Int64()
		o, e2 := row.Open.Int64()
		c, e3 := row.Close.Int64()
		at := time.Unix(0, ts).UTC()
		if e1 != nil || e2 != nil || e3 != nil || o <= 0 || c <= 0 || o == math.MaxInt64 || c == math.MaxInt64 || at.Before(start) || !at.Before(end) || len(bars) > 0 && !at.After(bars[len(bars)-1].first) {
			return nil, fmt.Errorf("invalid VIX minute bar")
		}
		bars = append(bars, vixMinute{first: at, last: at.Add(time.Minute - time.Nanosecond), open: float64(o) / 1e9, close: float64(c) / 1e9})
	}
	if len(bars) == 0 {
		return nil, fmt.Errorf("no historical VIX bars for %s", marketDate(start))
	}
	return bars, nil
}
