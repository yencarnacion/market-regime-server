package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"hash/fnv"
	"log"
	"math"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const openingWindow = 5 * time.Minute
const moveRefresh = 15 * time.Second

type moveRange struct {
	Spot    float64   `json:"spot"`
	ATM     float64   `json:"atm"`
	Dollars float64   `json:"dollars"`
	Percent float64   `json:"percent"`
	Low     float64   `json:"low"`
	High    float64   `json:"high"`
	QuoteAt time.Time `json:"quote_at"`
}

type moveSample struct {
	At      time.Time  `json:"at"` // Receipt time is the earliest a replay may use this reading.
	Status  string     `json:"status"`
	Range   *moveRange `json:"range,omitempty"`
	Opening bool       `json:"opening,omitempty"`
}

type moveResponse struct {
	OpeningStatus string     `json:"opening_status"`
	Symbol        string     `json:"symbol"`
	Date          string     `json:"date"`
	Status        string     `json:"status"`
	Opening       *moveRange `json:"opening,omitempty"`
	Remaining     *moveRange `json:"remaining,omitempty"`
	LastGood      *time.Time `json:"last_good,omitempty"`
	NextSession   string     `json:"next_session,omitempty"`

	openingRecorded bool // A captured opening takes precedence even when replay has not reached it.
}

type openingJob struct {
	symbol string
	day    tradingDay
}

type moveService struct {
	queue        chan openingJob
	historyLocks [32]sync.Mutex
	dbURL        string
	costCap      float64
	a            *alpaca
	m            *market
	dir          string
	now          func() time.Time
	locks        [32]sync.Mutex
	slots        chan struct{}
}

func newMoveService(m *market, a *alpaca) *moveService {
	return &moveService{queue: make(chan openingJob, 16), dbURL: "https://hist.databento.com/v0", costCap: a.cfg.openingBudget, a: a, m: m, dir: filepath.Join(filepath.Dir(a.cfg.statePath), "expected-moves"), now: time.Now, slots: make(chan struct{}, 4)}
}

type optionPair struct{ call, put stockQuote }

func occRoot(symbol string) string { return strings.NewReplacer(".", "", "-", "").Replace(symbol) }

func (s *moveService) chain(ctx context.Context, symbol, date string) (map[int]optionPair, error) {
	root := occRoot(symbol)
	prefix := root + strings.ReplaceAll(date[2:], "-", "")
	q := url.Values{"feed": {"opra"}, "expiration_date": {date}, "root_symbol": {root}, "limit": {"1000"}}
	out := map[int]optionPair{}
	for {
		var page struct {
			Snapshots map[string]struct {
				Quote stockQuote `json:"latestQuote"`
			} `json:"snapshots"`
			Next string `json:"next_page_token"`
		}
		if err := s.a.get(ctx, s.a.dataURL+"/v1beta1/options/snapshots/"+symbol, q, &page); err != nil {
			return nil, err
		}
		for key, row := range page.Snapshots {
			tail, ok := strings.CutPrefix(key, prefix)
			if !ok || len(tail) != 9 {
				continue
			}
			strike, err := strconv.Atoi(tail[1:])
			if err != nil || strike <= 0 {
				continue
			}
			pair := out[strike]
			switch tail[0] {
			case 'C':
				pair.call = row.Quote
			case 'P':
				pair.put = row.Quote
			default:
				continue
			}
			out[strike] = pair
		}
		if page.Next == "" {
			return out, nil
		}
		if page.Next == q.Get("page_token") {
			return nil, errors.New("repeated options page")
		}
		q.Set("page_token", page.Next)
	}
}

func nearestStrike(strikes []int, spot float64) int {
	atm := 0
	for i, k := range strikes {
		if math.Abs(float64(k)-spot*1000) < math.Abs(float64(strikes[atm])-spot*1000) {
			atm = i
		}
	}
	return atm
}

func weightedMove(stock stockQuote, chain map[int]optionPair, open, now time.Time) *moveRange {
	valid := func(q stockQuote) bool {
		return q.twoSided() && !q.Time.Before(open) && !q.Time.After(now) && now.Sub(q.Time) <= 30*time.Second
	}
	if !valid(stock) {
		return nil
	}
	spot := (stock.Bid + stock.Ask) / 2
	if stock.Ask-stock.Bid > math.Max(.02, .005*spot) {
		return nil
	}
	strikes := make([]int, 0, len(chain))
	for strike := range chain {
		strikes = append(strikes, strike)
	}
	sort.Ints(strikes)
	atm := nearestStrike(strikes, spot)
	if atm < 2 || atm+2 >= len(strikes) {
		return nil
	}
	earliest, latest := stock.Time, stock.Time
	var dollars float64
	for i, w := range []float64{.6, .3, .1} {
		for _, q := range []stockQuote{chain[strikes[atm+i]].call, chain[strikes[atm-i]].put} {
			mid := (q.Bid + q.Ask) / 2
			if !valid(q) || q.Ask-q.Bid > math.Max(.05, .25*mid) {
				return nil
			}
			if q.Time.Before(earliest) {
				earliest = q.Time
			}
			if q.Time.After(latest) {
				latest = q.Time
			}
			dollars += w * mid
		}
	}
	if latest.Sub(earliest) > 10*time.Second {
		return nil
	}
	return &moveRange{spot, float64(strikes[atm]) / 1000, dollars, 100 * dollars / spot, spot - dollars, spot + dollars, latest.UTC()}
}

func (s *moveService) observe(ctx context.Context, sym string, day tradingDay) moveSample {
	p := moveSample{Status: "provider_unavailable"}
	chain, err := s.chain(ctx, sym, day.Date)
	if err == nil && len(chain) == 0 {
		p.Status = "no_0dte"
	} else if err == nil {
		var stock struct {
			Quotes map[string]stockQuote `json:"quotes"`
		}
		err = s.a.get(ctx, s.a.dataURL+"/v2/stocks/quotes/latest", url.Values{"feed": {s.a.cfg.feed}, "symbols": {sym}}, &stock)
		if err == nil {
			p.Status = "unreliable"
			p.Range = weightedMove(stock.Quotes[sym], chain, day.Open, s.now())
			if p.Range != nil {
				p.Status = "ok"
			}
		}
	}
	p.At = s.now().UTC()
	if !p.At.Before(day.Close) {
		p.Status = "closed"
		p.Range = nil
	}
	return p
}

// On disk each line is one complete observation (including quality changes).
// A truncated final write must never hide earlier valid replay history.
func loadMoves(path string, until time.Time) (moveResponse, moveSample, error) {
	var view moveResponse
	var last moveSample
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		view.Status = "not_recorded"
		return view, last, nil
	}
	if err != nil {
		return view, last, err
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		var row moveSample
		if len(sc.Bytes()) == 0 {
			continue
		}
		if json.Unmarshal(sc.Bytes(), &row) != nil || row.At.IsZero() {
			continue
		}
		if row.Opening && row.Range != nil {
			view.openingRecorded = true
		}
		if row.At.After(until) {
			continue
		}
		if row.Opening && view.Opening == nil {
			view.Opening = row.Range
		}
		if row.Range != nil {
			at := row.Range.QuoteAt
			view.LastGood = &at
		}
		last = row
	}
	view.Status, view.Remaining = last.Status, last.Range
	if last.At.IsZero() {
		view.Status = "not_recorded"
	} else if until.Sub(last.At) > 45*time.Second && last.Status == "ok" {
		view.Status = "stale"
		view.Remaining = nil
	}
	return view, last, sc.Err()
}

func appendMove(path string, row moveSample) error {
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return err
	}
	b, err := json.Marshal(row)
	if err != nil {
		return err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	// A leading newline also separates a previously interrupted append.
	_, err = f.Write(append(append([]byte{'\n'}, b...), '\n'))
	return errors.Join(err, f.Close())
}

func (s *moveService) get(ctx context.Context, sym string, at time.Time, replay bool) (moveResponse, error) {
	h := fnv.New32a()
	_, _ = h.Write([]byte(sym))
	// Replay reads append-only observations and separate atomic opening files.
	if !replay {
		lock := &s.locks[h.Sum32()%uint32(len(s.locks))]
		lock.Lock()
		defer lock.Unlock()
		// Another client may have completed a refresh while this one waited.
		// Include its receipt time in the live cutoff.
		at = s.now()
	}
	date := marketDate(at)
	path := filepath.Join(s.dir, sym, date+".jsonl")
	view, last, err := loadMoves(path, at)
	view.Symbol, view.Date = sym, date
	if err != nil {
		return view, err
	}
	// A stored opening can be served even when provider services are unavailable.
	if view.Opening != nil {
		view.OpeningStatus = "ok"
	} else {
		view.OpeningStatus = "not_recorded"
	}
	if replay {
		day, e := s.dayFor(ctx, date)
		canBackfill := !view.openingRecorded && !s.now().Before(day.Open.Add(openingWindow))
		if e == nil && day.Date != "" && canBackfill && !at.Before(day.Open.Add(time.Minute)) {
			rec, status, e := s.historicalOpening(ctx, sym, day, at)
			if e != nil {
				view.OpeningStatus = "provider_unavailable"
			} else {
				view.OpeningStatus = status
				if rec != nil {
					view.Opening = rec.Range
					if (last.At.IsZero() || last.At.Before(rec.At)) && at.Sub(rec.At) <= moveRefresh {
						view.Remaining, view.Status, view.LastGood = rec.Range, "ok", &rec.Range.QuoteAt
					}
				}
				if status == "no_0dte" {
					view.Status = status
				}
			}
		}
		if e == nil && (day.Date == "" || at.Before(day.Open) || !at.Before(day.Close)) {
			view.Status = "closed"
			view.Remaining = nil
		}
		return view, nil
	}
	s.m.mu.RLock()
	cal := s.m.calendar
	s.m.mu.RUnlock()
	var day tradingDay
	for _, d := range cal.Days {
		if d.Date == date {
			day = d
		}
		if d.Date > date {
			view.NextSession = d.Date
			break
		}
	}
	if date < cal.From || date >= cal.Until {
		view.Status = "calendar_unavailable"
		view.Remaining = nil
		return view, nil
	}
	if view.Opening == nil && day.Date != "" && !at.Before(day.Open.Add(openingWindow)) {
		ledger, e := readLedger(filepath.Join(s.dir, sym, date+".opening.json"))
		switch {
		case e != nil:
			view.OpeningStatus = "archive_unavailable"
		case ledger.Sample != nil:
			view.Opening = ledger.Sample.Range
			view.OpeningStatus = "ok"
		case ledger.Empty:
			view.OpeningStatus = "no_0dte"
		case ledger.Blocked || ledger.Spent >= s.costCap && s.costCap > 0:
			view.OpeningStatus = "budget_limit"
		case len(ledger.Tried) >= 4:
			view.OpeningStatus = "unreliable"
		case s.a.cfg.dbKey != "" && s.costCap > 0:
			view.OpeningStatus = "pending"
			select {
			case s.queue <- openingJob{sym, day}:
			default:
			}
		}
	}
	if day.Date == "" || !at.Before(day.Close) || at.Before(day.Open) {
		view.Status = "closed"
		view.Remaining = nil
		return view, nil
	}
	ttl := moveRefresh
	if last.Status == "no_0dte" {
		ttl = 5 * time.Minute
	}
	if !last.At.IsZero() && at.Sub(last.At) < ttl {
		return view, nil
	}
	select {
	case s.slots <- struct{}{}:
		defer func() { <-s.slots }()
	case <-ctx.Done():
		return view, ctx.Err()
	}
	row := s.observe(ctx, sym, day)
	if ctx.Err() != nil {
		return view, ctx.Err()
	}
	row.Opening = row.Range != nil && view.Opening == nil && row.At.Before(day.Open.Add(openingWindow))
	if err := appendMove(path, row); err != nil {
		return view, err
	}
	if row.Opening {
		view.Opening = row.Range
		view.OpeningStatus = "ok"
	}
	view.Remaining, view.Status = row.Range, row.Status
	if row.Range != nil {
		view.LastGood = &row.Range.QuoteAt
	}
	return view, nil
}

func (s *moveService) serve(w http.ResponseWriter, r *http.Request) {
	sym := strings.ToUpper(strings.TrimSpace(r.URL.Query().Get("symbol")))
	if !symbolPattern.MatchString(sym) {
		http.Error(w, "one valid symbol is required", 400)
		return
	}
	at := s.now()
	replay := r.URL.Query().Has("as_of")
	if replay {
		t, e := time.Parse(time.RFC3339Nano, r.URL.Query().Get("as_of"))
		if e != nil || t.After(at) {
			http.Error(w, "as_of must be a past RFC3339 instant", 400)
			return
		}
		at = t
	}
	_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(25 * time.Second))
	ctx, cancel := context.WithTimeout(r.Context(), 20*time.Second)
	defer cancel()
	view, err := s.get(ctx, sym, at, replay)
	if err != nil {
		http.Error(w, "expected move unavailable", 503)
		return
	}
	_ = json.NewEncoder(w).Encode(view)
}

// Capture the configured watchlist and previously observed tickers at the open
// even if no client has opened the chart yet today.
func (s *moveService) captureOpen(ctx context.Context) {
	for ctx.Err() == nil {
		now := s.now()
		s.m.mu.RLock()
		session := s.m.calendar.session(now, s.a.cfg)
		s.m.mu.RUnlock()
		if session.Phase == "regular" && now.Before(session.Start.Add(openingWindow)) {
			symbols := slices.Clone(s.a.cfg.equities)
			entries, _ := os.ReadDir(s.dir)
			for _, e := range entries {
				if e.IsDir() && symbolPattern.MatchString(e.Name()) && !slices.Contains(symbols, e.Name()) {
					symbols = append(symbols, e.Name())
				}
			}
			for _, sym := range symbols {
				if ctx.Err() != nil || !s.now().Before(session.Start.Add(openingWindow)) {
					break
				}
				if _, err := s.get(ctx, sym, s.now(), false); err != nil && ctx.Err() == nil {
					log.Printf("expected move %s: %v", sym, err)
				}
			}
		}
		if !pause(ctx, 10*time.Second) {
			return
		}
	}
}

// History has an independent worker and lock set. Its latency, budget and
// entitlement do not participate in the live Alpaca refresh path.
func (s *moveService) backfillOpen(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case job := <-s.queue:
			timed, cancel := context.WithTimeout(ctx, 20*time.Second)
			_, _, err := s.historicalOpening(timed, job.symbol, job.day, s.now())
			cancel()
			if err != nil && ctx.Err() == nil {
				log.Printf("opening history %s: %v", job.symbol, err)
			}
		}
	}
}
