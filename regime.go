package main

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/url"
	"strings"
	"time"
)

type phaseChart struct {
	Start   time.Time  `json:"start"`
	Through time.Time  `json:"through"`
	Closes  []*float64 `json:"closes"`
}
type phaseTape struct {
	Chart          *phaseChart
	start, through time.Time
	feed           string
	bars           map[string][]bar
}

func (a *alpaca) updateTape(ctx context.Context, s sessionInfo, now time.Time) error {
	if s.Start == nil {
		return errors.New("no scheduled phase")
	}
	through := now.UTC().Truncate(time.Minute)
	feed := s.Feed
	if feed == "overnight" {
		feed = "boats"
		through = through.Add(-16 * time.Minute)
	}
	if !through.After(*s.Start) {
		return errors.New("waiting for completed minutes")
	}
	old := a.tape
	same := old.start.Equal(*s.Start) && old.feed == feed
	if same && !through.After(old.through) {
		return nil
	}
	start := *s.Start
	if same && old.through.Add(-2*time.Minute).After(start) {
		start = old.through.Add(-2 * time.Minute)
	}
	symbols := []string{"SPY", "QQQ"}
	q := url.Values{"symbols": {strings.Join(symbols, ",")}, "timeframe": {"1Min"}, "start": {start.Format(time.RFC3339)}, "end": {through.Add(-time.Nanosecond).Format(time.RFC3339Nano)}, "limit": {"10000"}, "feed": {feed}, "adjustment": {"raw"}}
	var page struct {
		Bars map[string][]bar `json:"bars"`
		Next string           `json:"next_page_token"`
	}
	// Two ETFs and a single phase fit comfortably inside the provider's 10k bar limit.
	if err := a.get(ctx, a.dataURL+"/v2/stocks/bars", q, &page); err != nil {
		return err
	}
	if page.Next != "" {
		return errors.New("incomplete phase bar response")
	}
	tape := phaseTape{start: *s.Start, through: through, feed: feed, bars: map[string][]bar{}}
	for _, sym := range symbols {
		slots := make([]bar, int(through.Sub(*s.Start)/time.Minute))
		if same {
			copy(slots, old.bars[sym])
		}
		for _, b := range page.Bars[sym] {
			if !b.Time.Before(start) && b.Time.Before(through) && b.Close > 0 && b.Volume > 0 {
				slots[int(b.Time.Sub(*s.Start)/time.Minute)] = b
			}
		}
		tape.bars[sym] = slots
	}
	line := &phaseChart{Start: tape.start, Through: tape.through, Closes: make([]*float64, len(tape.bars["SPY"]))}
	for i, b := range tape.bars["SPY"] {
		if b.Close > 0 {
			line.Closes[i] = &b.Close
		}
	}
	tape.Chart = line
	a.tape = tape
	return nil
}

type tapeStats struct {
	Efficiency float64 `json:"efficiency"`
	VWAP       float64 `json:"vwap"`
	Price      float64 `json:"price"`
	Low        float64 `json:"phase_low"`
	Move       float64 `json:"move_pct"`
	Crossings  int     `json:"crossings"`
	Count      int     `json:"minutes"`
	Direction  int     `json:"direction"`
}

func sign(x float64) int {
	if x > 0 {
		return 1
	}
	if x < 0 {
		return -1
	}
	return 0
}
func describeTape(bars []bar) (tapeStats, bool) {
	var r tapeStats
	if len(bars) < 20 {
		return r, false
	}
	begin := max(0, len(bars)-30)
	var pv, vol, first, prev, path float64
	var side, gap, validVWAP int
	for i, b := range bars {
		if b.Volume <= 0 || b.VWAP <= 0 || b.Close <= 0 {
			if i >= begin {
				gap++
				if gap > 2 {
					return r, false
				}
			}
			continue
		}
		gap = 0
		validVWAP++
		pv += float64(b.Volume) * b.VWAP
		vol += float64(b.Volume)
		if b.Low > 0 && (r.Low == 0 || b.Low < r.Low) {
			r.Low = b.Low
		}
		if i < begin {
			continue
		}
		if first == 0 {
			first = b.Close
		} else {
			path += math.Abs(b.Close - prev)
		}
		prev = b.Close
		r.Price = b.Close
		r.Count++
		r.VWAP = pv / vol
		next := sign(b.Close - r.VWAP)
		if next != 0 {
			if side != 0 && side != next {
				r.Crossings++
			}
			side = next
		}
	}
	if r.Count < 20 || r.Count*5 < (len(bars)-begin)*4 || gap > 1 || validVWAP*5 < len(bars)*4 || first <= 0 {
		return r, false
	}
	r.Move = 100 * (r.Price/first - 1)
	if path > 0 {
		r.Efficiency = math.Abs(r.Price-first) / path
	}
	if r.Efficiency >= 0.30 && math.Abs(r.Move) >= 0.08 && sign(r.Move) == sign(r.Price-r.VWAP) {
		r.Direction = sign(r.Move)
	}
	return r, true
}

type pulsePoint struct {
	At       time.Time `json:"at"`
	Net      int       `json:"net"`
	Compared int       `json:"compared"`
}
type assessment struct {
	Outcomes  *setupHistory `json:"outcomes,omitempty"`
	Bias      string        `json:"bias"`
	Breakouts string        `json:"breakouts"`
	Reversion string        `json:"reversion"`
	Quality   string        `json:"quality"`
	Phase     string        `json:"phase"`
	AsOf      *time.Time    `json:"as_of,omitempty"`
	Reasons   []string      `json:"reasons"`
	Tape      *tapeStats    `json:"tape,omitempty"`
}

func waiting(phase, reason string) assessment {
	return assessment{Bias: "neutral", Breakouts: "unrated", Reversion: "unrated", Quality: "insufficient", Phase: phase, Reasons: []string{reason}}
}
func evaluate(s sessionInfo, d dashboard, t phaseTape, now time.Time) assessment {
	if s.Phase == "closed" {
		r := waiting(s.Phase, "Last completed session and next opening are shown below.")
		r.Quality = "closed"
		return r
	}
	if s.Phase == "unknown" || s.Start == nil {
		return waiting(s.Phase, "Exchange calendar unavailable.")
	}
	if !t.start.Equal(*s.Start) || now.Sub(t.through) > 2*time.Minute || s.Feed == "overnight" {
		return waiting(s.Phase, "Waiting for timely phase data. Delayed observations are excluded.")
	}
	spy, ok := describeTape(t.bars["SPY"])
	qqq, second := describeTape(t.bars["QQQ"])
	if !ok || !second {
		return waiting(s.Phase, "Need 20 liquid minutes in both SPY and QQQ, with adequate phase coverage.")
	}
	result := assessment{Bias: "neutral", Breakouts: "mixed", Reversion: "mixed", Quality: "limited", Phase: s.Phase, AsOf: &t.through, Tape: &spy}
	votes := []int{spy.Direction, qqq.Direction}
	phaseReturn := func(q quote) *float64 {
		if s.Phase == "afterhours" {
			return q.PhaseChangePct
		}
		return q.ChangePct
	}
	sectorsUp, eligible := 0, 0
	for _, q := range d.Sectors {
		if q.State == "current" && q.AsOf != nil && !q.AsOf.Before(*s.Start) && now.Sub(*q.AsOf) <= 2*time.Minute && phaseReturn(q.quote) != nil {
			eligible++
			if *phaseReturn(q.quote) > 0 {
				sectorsUp++
			}
		}
	}
	sideOfShare := func(up, total int) int {
		if up*100 >= total*62 {
			return 1
		}
		if up*100 <= total*38 {
			return -1
		}
		return 0
	}
	if eligible >= 7 {
		votes = append(votes, sideOfShare(sectorsUp, eligible))
	}
	b := d.Breadth
	if s.Phase == "regular" && b.State == "current" && b.AsOf != nil && now.Sub(*b.AsOf) <= 2*time.Minute && b.Session == s.TradeDate && b.FreshCompared >= max(3, b.UniverseSize/2) {
		votes = append(votes, sideOfShare(b.FreshAdvancing, b.FreshCompared))
	}
	if n := len(d.Pulse); s.Phase == "regular" && n > 0 {
		p := d.Pulse[n-1]
		if !p.At.Before(*s.Start) && now.Sub(p.At) <= 2*time.Minute && p.Compared >= max(10, b.UniverseSize/4) {
			side := 0
			if float64(absInt(p.Net))/float64(p.Compared) >= 0.25 {
				side = sign(float64(p.Net))
			}
			votes = append(votes, side)
		}
	}
	vote := 0
	for _, v := range votes {
		vote += v
	}
	for _, q := range d.Indices {
		if q.Symbol == "VIX" && q.State == "current" && q.Change15mPct != nil && q.AsOf != nil && now.Sub(*q.AsOf) <= 2*time.Minute && !q.AsOf.Add(-15*time.Minute).Before(*s.Start) && math.Abs(*q.Change15mPct) >= 1 {
			// Volatility can temper a directional reading, but cannot create one.
			if sign(*q.Change15mPct) == sign(float64(vote)) {
				vote -= sign(float64(vote))
			}
			result.Reasons = append(result.Reasons, fmt.Sprintf("VIX %+.1f%% over 15 min.", *q.Change15mPct))
		}
	}
	// Correlated macro shocks temper setup quality without presuming that oil or gold
	// always imply a fixed direction for equities.
	shocks := 0
	for _, q := range d.Macro {
		if q.State != "current" || q.AsOf == nil || now.Sub(*q.AsOf) > 2*time.Minute || q.AsOf.Before(*s.Start) {
			continue
		}
		if q.Symbol == "TNX" {
			if q.Change15mPct != nil && !q.AsOf.Add(-15*time.Minute).Before(*s.Start) && math.Abs(*q.Change15mPct) >= 1 {
				shocks++
			}
			continue
		}
		limits := map[string]float64{"UUP": 0.75, "GLD": 1.5, "USO": 3}
		if limit, exists := limits[q.Symbol]; exists && phaseReturn(q) != nil && math.Abs(*phaseReturn(q)) >= limit {
			shocks++
		}
	}
	if len(votes) >= 3 && s.Phase == "regular" {
		result.Quality = "supported"
	}
	concordant := spy.Direction != 0 && spy.Direction == qqq.Direction
	if concordant && vote*spy.Direction >= 2 {
		if spy.Direction > 0 {
			result.Bias = "bullish"
		} else {
			result.Bias = "bearish"
		}
		if eligible >= 7 && vote*spy.Direction >= 3 && spy.Efficiency >= 0.40 {
			result.Breakouts = "favorable"
			result.Reversion = "unfavorable"
		}
	} else if spy.Efficiency < 0.25 && qqq.Efficiency < 0.30 && spy.Crossings >= 2 && math.Abs(float64(vote)) <= 1 {
		result.Reversion = "favorable"
		result.Breakouts = "unfavorable"
	}
	if shocks >= 2 {
		result.Quality = "limited"
		if result.Breakouts == "favorable" {
			result.Breakouts = "mixed"
		}
		if result.Reversion == "favorable" {
			result.Reversion = "mixed"
		}
		result.Reasons = append(result.Reasons, "Multiple cross-asset shocks reduce setup conviction.")
	}
	history := replaySetups(t.bars["SPY"])
	result.Outcomes = &history
	if history.Breakouts.Trials >= 5 && history.Breakouts.Hits*4 <= history.Breakouts.Trials && result.Breakouts == "favorable" {
		result.Breakouts = "mixed"
	}
	if history.Reversions.Trials >= 5 && history.Reversions.Hits*4 <= history.Reversions.Trials && result.Reversion == "favorable" {
		result.Reversion = "mixed"
	}
	result.Reasons = append([]string{fmt.Sprintf("SPY %+.2f%% in %d bars · %.0f%% path efficiency · %d VWAP crossings.", spy.Move, spy.Count, 100*spy.Efficiency, spy.Crossings), fmt.Sprintf("QQQ %+.2f%% · %d of %d eligible sectors advancing.", qqq.Move, sectorsUp, eligible)}, result.Reasons...)
	return result
}
func absInt(n int) int {
	if n < 0 {
		return -n
	}
	return n
}

type announcement struct {
	ID   string    `json:"id"`
	At   time.Time `json:"at"`
	Text string    `json:"text"`
}
type transitionTracker struct {
	session, candidate, confirmed string
	first, lastBar, lastAlert     time.Time
	event                         *announcement
}

func (t *transitionTracker) update(r assessment, s sessionInfo, now time.Time) *announcement {
	key := s.TradeDate + "/" + s.Phase + "/" + s.Feed
	if t.session != key {
		*t = transitionTracker{session: key, lastAlert: t.lastAlert}
	}
	if r.AsOf == nil || r.Quality == "insufficient" || r.Quality == "closed" {
		t.candidate = ""
		t.event = nil
		return nil
	}
	if r.AsOf.Equal(t.lastBar) {
		return t.event
	}
	if !t.lastBar.IsZero() && r.AsOf.Sub(t.lastBar) != time.Minute {
		t.candidate = ""
		t.event = nil
	}
	t.lastBar = *r.AsOf
	signal := r.Bias + "/" + r.Breakouts + "/" + r.Reversion
	if signal != t.candidate {
		t.first = *r.AsOf
		t.candidate = signal
	}
	if r.AsOf.Sub(t.first) < 2*time.Minute || t.confirmed == signal {
		return t.event
	}
	if t.confirmed == "" && signal == "neutral/mixed/mixed" {
		t.confirmed = signal
		return nil
	}
	if !t.lastAlert.IsZero() && now.Sub(t.lastAlert) < 10*time.Minute {
		return t.event
	}
	t.confirmed = signal
	t.lastAlert = now.UTC()
	bias := map[string]string{"bullish": "alcista", "bearish": "bajista", "neutral": "neutral"}[r.Bias]
	label := map[string]string{"mixed": "mixtas", "favorable": "favorables", "unfavorable": "desfavorables"}
	msg := fmt.Sprintf("Sesgo %s. Condiciones %s para rupturas y %s para la reversión al precio medio ponderado por volumen.", bias, label[r.Breakouts], label[r.Reversion])
	if r.Quality == "limited" {
		msg += " Cobertura limitada."
	}
	t.event = &announcement{key + "/" + t.lastBar.UTC().Format(time.RFC3339), t.lastAlert, msg}
	return t.event
}
