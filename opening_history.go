package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"math"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// Reservations are persisted before downloading, including failed or interrupted
// downloads. A retry cannot accidentally authorize the same expense twice.
type openingLedger struct {
	Blocked bool         `json:"budget_limit,omitempty"`
	Spent   float64      `json:"estimated_usd"`
	Tried   map[int]bool `json:"tried"`
	Sample  *moveSample  `json:"sample,omitempty"`
	Empty   bool         `json:"no_expiration,omitempty"`
}

func readLedger(path string) (openingLedger, error) {
	ledger := openingLedger{Tried: map[int]bool{}}
	if b, err := os.ReadFile(path); err == nil {
		if e := json.Unmarshal(b, &ledger); e != nil || ledger.Tried == nil {
			return ledger, errors.New("invalid opening ledger")
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return ledger, err
	}
	return ledger, nil
}

func saveLedger(path string, l openingLedger) error {
	data, err := json.Marshal(l)
	if err != nil {
		return err
	}
	return writeState(path, data)
}
func (s *moveService) dbRequest(ctx context.Context, method string, q url.Values) (*http.Response, error) {
	r, err := http.NewRequestWithContext(ctx, "GET", s.dbURL+"/"+method+"?"+q.Encode(), nil)
	if err != nil {
		return nil, err
	}
	r.SetBasicAuth(s.a.cfg.dbKey, "")
	res, err := s.a.client.Do(r)
	if err != nil {
		return nil, err
	}
	if res.StatusCode != 200 {
		res.Body.Close()
		return nil, fmt.Errorf("Databento HTTP %d", res.StatusCode)
	}
	return res, nil
}

func (s *moveService) dayFor(ctx context.Context, date string) (tradingDay, error) {
	s.m.mu.RLock()
	cal := s.m.calendar
	s.m.mu.RUnlock()
	if date >= cal.From && date < cal.Until {
		for _, d := range cal.Days {
			if d.Date == date {
				return d, nil
			}
		}
		return tradingDay{}, nil
	}
	var days []struct{ Date, Open, Close string }
	if err := s.a.get(ctx, s.a.accountURL+"/v2/calendar", url.Values{"start": {date}, "end": {date}}, &days); err != nil {
		return tradingDay{}, err
	}
	if len(days) == 0 {
		return tradingDay{}, nil
	}
	o, e := time.ParseInLocation("2006-01-02 15:04", date+" "+days[0].Open, marketZone)
	c, f := time.ParseInLocation("2006-01-02 15:04", date+" "+days[0].Close, marketZone)
	if e != nil || f != nil || days[0].Date != date || !c.After(o) {
		return tradingDay{}, errors.New("invalid calendar")
	}
	return tradingDay{date, o.UTC(), c.UTC()}, nil
}

func (s *moveService) historicalStrikes(ctx context.Context, symbol, date string) (map[int]optionPair, error) {
	state := "active"
	if date < marketDate(s.now()) {
		state = "inactive"
	}
	q := url.Values{"underlying_symbols": {symbol}, "expiration_date": {date}, "status": {state}, "limit": {"10000"}}
	prefix := occRoot(symbol) + strings.ReplaceAll(date[2:], "-", "")
	result := map[int]optionPair{}
	for {
		var page struct {
			Contracts []struct{ Symbol string } `json:"option_contracts"`
			Next      string                    `json:"next_page_token"`
		}
		if err := s.a.get(ctx, s.a.accountURL+"/v2/options/contracts", q, &page); err != nil {
			return nil, err
		}
		for _, r := range page.Contracts {
			tail, ok := strings.CutPrefix(r.Symbol, prefix)
			if !ok || len(tail) != 9 || !strings.Contains("PC", tail[:1]) {
				continue
			}
			k, e := strconv.Atoi(tail[1:])
			if e == nil && k > 0 {
				result[k] = optionPair{}
			}
		}
		if page.Next == "" {
			return result, nil
		}
		if q.Get("page_token") == page.Next {
			return nil, errors.New("repeated contract page")
		}
		q.Set("page_token", page.Next)
	}
}

// Reconstruct a point-in-time stock NBBO and the six expiring option NBBOs
// ending at the same sample boundary. Only the short opening window is billable.
func (s *moveService) historicalOpening(ctx context.Context, symbol string, day tradingDay, at time.Time) (*moveSample, string, error) {
	path := filepath.Join(s.dir, symbol, day.Date+".opening.json")
	h := fnv.New32a()
	_, _ = h.Write([]byte(path))
	l := &s.historyLocks[h.Sum32()%uint32(len(s.historyLocks))]
	l.Lock()
	defer l.Unlock()
	// Two servers or a smoke process can share an archive directory.
	// The file lock covers the cost check, reservation and result together.
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return nil, "", err
	}
	guard, err := os.OpenFile(path+".lock", os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, "", err
	}
	defer guard.Close()
	for {
		err = syscall.Flock(int(guard.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if err == nil {
			break
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, "", err
		}
		if !pause(ctx, 50*time.Millisecond) {
			return nil, "", ctx.Err()
		}
	}
	ledger, err := readLedger(path)
	if err != nil {
		return nil, "", err
	}
	if ledger.Sample != nil {
		if ledger.Sample.At.After(at) {
			return nil, "pending", nil
		}
		return ledger.Sample, "ok", nil
	}
	if ledger.Empty {
		return nil, "no_0dte", nil
	}
	if ledger.Blocked || (s.costCap > 0 && ledger.Spent >= s.costCap) {
		return nil, "budget_limit", nil
	}
	if s.a.cfg.dbKey == "" || s.costCap <= 0 {
		return nil, "not_recorded", nil
	}
	if len(occRoot(symbol)) > 6 {
		return nil, "not_recorded", nil
	}
	var chain map[int]optionPair
	for minute := 1; minute <= 4; minute++ {
		end := day.Open.Add(time.Duration(minute) * time.Minute)
		if at.Before(end) {
			return nil, "pending", nil
		}
		if ledger.Tried[minute] {
			continue
		}
		var err error
		if chain == nil {
			chain, err = s.historicalStrikes(ctx, symbol, day.Date)
			if err != nil {
				return nil, "", err
			}
			if len(chain) == 0 {
				ledger.Empty = true
				return nil, "no_0dte", saveLedger(path, ledger)
			}
		}
		var stocks struct {
			Quotes []stockQuote `json:"quotes"`
		}
		q := url.Values{"start": {end.Add(-10 * time.Second).Format(time.RFC3339Nano)}, "end": {end.Format(time.RFC3339Nano)}, "feed": {s.a.cfg.feed}, "limit": {"1"}, "sort": {"desc"}}
		if err = s.a.get(ctx, s.a.dataURL+"/v2/stocks/"+symbol+"/quotes", q, &stocks); err != nil {
			return nil, "", err
		}
		if len(stocks.Quotes) == 0 || !stocks.Quotes[0].twoSided() {
			ledger.Tried[minute] = true
			if err = saveLedger(path, ledger); err != nil {
				return nil, "", err
			}
			continue
		}
		spot := stocks.Quotes[0]
		strikes := make([]int, 0, len(chain))
		for k := range chain {
			strikes = append(strikes, k)
		}
		sort.Ints(strikes)
		i := nearestStrike(strikes, (spot.Ask+spot.Bid)/2)
		if i < 2 || i+2 >= len(strikes) {
			return nil, "insufficient_strikes", nil
		}
		type contract struct {
			strike int
			call   bool
		}
		names := map[string]contract{}
		var symbols []string
		for off := 0; off < 3; off++ {
			for _, call := range []bool{true, false} {
				k, side := strikes[i-off], "P"
				if call {
					k, side = strikes[i+off], "C"
				}
				name := fmt.Sprintf("%-6s%s%s%08d", occRoot(symbol), strings.ReplaceAll(day.Date[2:], "-", ""), side, k)
				names[name] = contract{k, call}
				symbols = append(symbols, name)
			}
		}
		q = url.Values{"dataset": {"OPRA.PILLAR"}, "schema": {"cbbo-1s"}, "stype_in": {"raw_symbol"}, "symbols": {strings.Join(symbols, ",")}, "start": {end.Add(-5 * time.Second).Format(time.RFC3339Nano)}, "end": {end.Format(time.RFC3339Nano)}}
		estimate, e := s.dbRequest(ctx, "metadata.get_cost", q)
		if e != nil {
			return nil, "", e
		}
		var cost float64
		err = json.NewDecoder(estimate.Body).Decode(&cost)
		estimate.Body.Close()
		if err != nil || math.IsNaN(cost) || cost < 0 {
			return nil, "", errors.New("invalid cost estimate")
		}
		if ledger.Spent+cost > s.costCap {
			ledger.Blocked = true
			return nil, "budget_limit", saveLedger(path, ledger)
		}
		ledger.Tried[minute] = true
		ledger.Spent += cost
		if err = saveLedger(path, ledger); err != nil {
			return nil, "", err
		}
		q.Set("map_symbols", "true")
		q.Set("encoding", "json")
		q.Set("pretty_ts", "false")
		q.Set("pretty_px", "false")
		res, e := s.dbRequest(ctx, "timeseries.get_range", q)
		if e != nil {
			return nil, "", e
		}
		book := map[int]optionPair{}
		for k := range chain {
			book[k] = optionPair{}
		}
		dec := json.NewDecoder(io.LimitReader(res.Body, 1<<20))
		for {
			var row struct {
				Symbol string
				Recv   json.Number `json:"ts_recv"`
				HD     struct {
					Event json.Number `json:"ts_event"`
				} `json:"hd"`
				Levels []struct {
					Bid json.Number `json:"bid_px"`
					Ask json.Number `json:"ask_px"`
				}
			}
			err = dec.Decode(&row)
			if err != nil {
				break
			}
			c, ok := names[row.Symbol]
			if !ok || len(row.Levels) == 0 {
				continue
			}
			ts, e1 := row.HD.Event.Int64()
			recv, e2 := row.Recv.Int64()
			bid, e3 := row.Levels[0].Bid.Int64()
			ask, e4 := row.Levels[0].Ask.Int64()
			if e1 != nil || e2 != nil || e3 != nil || e4 != nil || recv > end.UnixNano() {
				continue
			}
			b := stockQuote{Time: time.Unix(0, ts).UTC()}
			if bid != math.MaxInt64 && ask != math.MaxInt64 {
				b.Bid = float64(bid) / 1e9
				b.Ask = float64(ask) / 1e9
			}
			p := book[c.strike]
			if c.call {
				p.call = b
			} else {
				p.put = b
			}
			book[c.strike] = p
		}
		res.Body.Close()
		if err != io.EOF {
			return nil, "", err
		}
		if rng := weightedMove(spot, book, day.Open, end); rng != nil {
			ledger.Sample = &moveSample{At: end, Status: "ok", Range: rng, Opening: true}
			return ledger.Sample, "ok", saveLedger(path, ledger)
		}
	}
	return nil, "unreliable", nil
}
