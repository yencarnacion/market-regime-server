package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"time"
)

type tradingDay struct {
	Date  string    `json:"date"`
	Open  time.Time `json:"open"`
	Close time.Time `json:"close"`
}
type exchangeCalendar struct {
	From    string       `json:"from"`
	Until   string       `json:"until"`
	Fetched string       `json:"fetched"`
	Days    []tradingDay `json:"days"`
}
type sessionInfo struct {
	TimeZone  string     `json:"time_zone"`
	Phase     string     `json:"phase"`
	Venue     string     `json:"venue"`
	TradeDate string     `json:"trade_date,omitempty"`
	Start     *time.Time `json:"start,omitempty"`
	End       *time.Time `json:"end,omitempty"`
	NextOpen  *time.Time `json:"next_open,omitempty"`
	LastClose *time.Time `json:"last_close,omitempty"`
	Feed      string     `json:"feed"`
}

func easternHour(day time.Time, offset, hour int) time.Time {
	d := day.In(marketZone).AddDate(0, 0, offset)
	return time.Date(d.Year(), d.Month(), d.Day(), hour, 0, 0, 0, marketZone).UTC()
}
func (cal exchangeCalendar) session(now time.Time, cfg config) sessionInfo {
	s := sessionInfo{TimeZone: "America/New_York", Phase: "unknown", Venue: "unknown", Feed: cfg.feed}
	date := marketDate(now)
	if len(cal.Days) == 0 || date < cal.From || date >= cal.Until {
		return s
	}
	s.Phase, s.Venue = "closed", "closed"
	for _, d := range cal.Days {
		night := easternHour(d.Open, -1, 20)
		pre := easternHour(d.Open, 0, 4)
		lateEnd := d.Close.Add(4 * time.Hour)
		if !d.Close.After(now) {
			s.LastClose = &d.Close
		}
		if d.Open.After(now) && s.NextOpen == nil {
			s.NextOpen = &d.Open
		}
		if now.Before(night) {
			if s.Phase == "closed" && s.End == nil {
				if cfg.nightFeed == "sip" {
					if d.Date >= "2026-12-07" {
						night = easternHour(d.Open, -1, 21)
					} else {
						night = pre
					}
				}
				s.End = &night
			}
			break
		}
		if !now.Before(lateEnd) {
			continue
		}
		s.TradeDate = d.Date
		switch {
		case now.Before(pre):
			s.Phase, s.Venue, s.Start, s.End = "overnight", "ATS only", &night, &pre
			if d.Date >= "2026-12-07" {
				venueOpen := easternHour(d.Open, -1, 21)
				if !now.Before(venueOpen) {
					s.Venue = "overnight"
					if cfg.nightFeed == "sip" {
						s.Start = &venueOpen
					}
				} else {
					s.Venue = "exchange pause"
				}
			}
			if cfg.nightFeed == "sip" && s.Venue != "overnight" {
				s.Phase = "closed"
				reopen := easternHour(d.Open, -1, 21)
				if d.Date < "2026-12-07" {
					reopen = pre
				}
				s.End = &reopen
			} else {
				s.Feed = cfg.nightFeed
				if s.Feed == "auto" {
					s.Feed = "boats"
				}
			}
		case now.Before(d.Open):
			s.Phase, s.Venue, s.Start, s.End = "premarket", "premarket", &pre, &d.Open
		case now.Before(d.Close):
			s.Phase, s.Venue, s.Start, s.End = "regular", "regular", &d.Open, &d.Close
		default:
			s.Phase, s.Venue, s.Start, s.End = "afterhours", "afterhours", &d.Close, &lateEnd
		}
	}
	return s
}

func (a *alpaca) refreshCalendar(ctx context.Context, m *market, now time.Time) error {
	today := marketDate(now)
	if a.schedule.Fetched == today {
		return nil
	}
	from, until := marketDate(now.AddDate(0, 0, -16)), marketDate(now.AddDate(0, 0, 16))
	var entries []struct{ Date, Open, Close string }
	err := a.get(ctx, a.accountURL+"/v2/calendar", url.Values{"start": {from}, "end": {until}}, &entries)
	if err != nil {
		return err
	}
	cal := exchangeCalendar{From: from, Until: until, Fetched: today}
	for _, e := range entries {
		o, err := time.ParseInLocation("2006-01-02 15:04", e.Date+" "+e.Open, marketZone)
		c, err2 := time.ParseInLocation("2006-01-02 15:04", e.Date+" "+e.Close, marketZone)
		if err != nil || err2 != nil || !c.After(o) {
			return errors.New("invalid trading calendar")
		}
		cal.Days = append(cal.Days, tradingDay{e.Date, o.UTC(), c.UTC()})
	}
	if len(cal.Days) == 0 {
		return errors.New("empty trading calendar")
	}
	sort.Slice(cal.Days, func(i, j int) bool { return cal.Days[i].Date < cal.Days[j].Date })
	a.schedule = cal
	m.mu.Lock()
	m.calendar = cal
	m.mu.Unlock()
	return nil
}

// Write a small atomic checkpoint. Intraday bars can be reconstructed from Alpaca.
type checkpoint struct {
	LastRegular *closeReview     `json:"last_regular,omitempty"`
	Calendar    exchangeCalendar `json:"calendar"`
	Review      *closeReview     `json:"review,omitempty"`
}

func (a *alpaca) restore(m *market) {
	if a.cfg.statePath == "" {
		return
	}
	data, err := os.ReadFile(a.cfg.statePath)
	if err != nil {
		return
	}
	var saved checkpoint
	if json.Unmarshal(data, &saved) != nil {
		return
	}
	a.schedule = saved.Calendar
	m.mu.Lock()
	m.calendar = saved.Calendar
	m.review = saved.Review
	m.lastRegular = saved.LastRegular
	m.mu.Unlock()
}
func (a *alpaca) save(m *market) error {
	if a.cfg.statePath == "" {
		return nil
	}
	m.mu.RLock()
	saved := checkpoint{m.lastRegular, m.calendar, m.review}
	m.mu.RUnlock()
	data, err := json.Marshal(saved)
	if err != nil {
		return err
	}
	return writeState(a.cfg.statePath, data)
}

func writeState(path string, data []byte) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, ".session-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	_, err = f.Write(data)
	cerr := f.Close()
	if err != nil {
		return err
	}
	if cerr != nil {
		return cerr
	}
	return os.Rename(f.Name(), path)
}
