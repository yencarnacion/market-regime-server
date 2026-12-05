package main

import (
	"fmt"
	"log"
	"sync"
	"time"
	_ "time/tzdata"
)

var marketZone = func() *time.Location {
	loc, err := time.LoadLocation("America/New_York")
	if err != nil {
		panic(err)
	}
	return loc
}()

func marketDate(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.In(marketZone).Format(time.DateOnly)
}

func equityTradeDate(at time.Time) string {
	local := at.In(marketZone)
	if local.Hour() >= 20 {
		local = local.AddDate(0, 0, 1)
	}
	return local.Format(time.DateOnly)
}

type quote struct {
	Feed           string     `json:"feed,omitempty"`
	BidAsk         *bidAsk    `json:"bid_ask,omitempty"`
	PhaseChangePct *float64   `json:"phase_change_pct,omitempty"`
	Symbol         string     `json:"symbol"`
	Value          *float64   `json:"value"`
	AsOf           *time.Time `json:"as_of"`
	State          string     `json:"state"`
	PreviousClose  *float64   `json:"previous_close,omitempty"`
	ChangePct      *float64   `json:"change_pct,omitempty"`
	Change5mPct    *float64   `json:"change_5m_pct,omitempty"`
	Change15mPct   *float64   `json:"change_15m_pct,omitempty"`
}

type bidAsk struct {
	Bid   float64   `json:"bid"`
	Ask   float64   `json:"ask"`
	AsOf  time.Time `json:"as_of"`
	Feed  string    `json:"feed"`
	State string    `json:"state"`
}

type sectorQuote struct {
	quote
	Name  string   `json:"name"`
	VsSPY *float64 `json:"vs_spy_pp,omitempty"`
}

type breadth struct {
	awaitingPrint   int        // Last known price predates this regular session.
	FreshAdvancing  int        `json:"fresh_advancing"`
	FreshCompared   int        `json:"fresh_compared"`
	Universe        string     `json:"universe"`
	Session         string     `json:"session,omitempty"`
	AsOf            *time.Time `json:"as_of"`
	UniverseSize    int        `json:"universe_size"`
	Advancing       int        `json:"advancing"`
	Declining       int        `json:"declining"`
	Unchanged       int        `json:"unchanged"`
	ComparedToClose int        `json:"compared_to_close"`
	AboveVWAP       int        `json:"above_vwap"`
	ComparedToVWAP  int        `json:"compared_to_vwap"`
	AboveVWAPPct    *float64   `json:"above_vwap_pct"`
	State           string     `json:"state"`
}

type source struct {
	Status string `json:"status"`
	Detail string `json:"detail,omitempty"`
}

// Coverage describes the same observation set the client sees. Untraded
// members stay in the universe and out of both comparison denominators.
func (b breadth) coverage() source {
	detail := fmt.Sprintf("A/D %d/%d · VWAP %d/%d", b.ComparedToClose, b.UniverseSize, b.ComparedToVWAP, b.UniverseSize)
	if b.awaitingPrint > 0 {
		detail += fmt.Sprintf(" · awaiting a regular-session price for %d", b.awaitingPrint)
	}
	if b.State == "stale" {
		return source{"partial", detail + " · prices are stale"}
	}
	compared := min(b.ComparedToClose, b.ComparedToVWAP)
	// Allow normal nonparticipation only when both comparisons cover at
	// least 95% and all remaining members have a known pre-session price.
	if b.UniverseSize > 0 && compared*100 >= 95*b.UniverseSize && compared+b.awaitingPrint == b.UniverseSize {
		return source{"ok", detail}
	}
	return source{"partial", detail}
}

type dashboard struct {
	HistoryRevision int64             `json:"history_revision,omitempty"`
	NasdaqETF       quote             `json:"nasdaq_etf"`
	VIXChart        *vixChart         `json:"vix_chart,omitempty"`
	PhaseChart      *phaseChart       `json:"phase_chart,omitempty"`
	Session         sessionInfo       `json:"session"`
	Regime          assessment        `json:"regime"`
	Review          *closeReview      `json:"last_session,omitempty"`
	Macro           []quote           `json:"macro"`
	Pulse           []pulsePoint      `json:"price_pressure,omitempty"`
	Announcement    *announcement     `json:"announcement,omitempty"`
	BenchmarkChart  *benchmarkChart   `json:"benchmark_chart,omitempty"`
	Sectors         []sectorQuote     `json:"sectors"`
	SectorBenchmark quote             `json:"sector_benchmark"`
	Version         int               `json:"schema_version"`
	GeneratedAt     time.Time         `json:"generated_at"`
	EquityFeed      string            `json:"equity_feed"`
	IndexDataset    string            `json:"index_dataset"`
	Sources         map[string]source `json:"sources"`
	Equities        []quote           `json:"equities"`
	Indices         []quote           `json:"indices"`
	Breadth         breadth           `json:"breadth"`
}

type market struct {
	history           historyBook
	live              liveEquities
	vixBook           vixBook
	observedSession   sessionInfo
	phaseChart        *phaseChart
	calendar          exchangeCalendar
	lastRegular       *closeReview
	review            *closeReview
	regime            assessment
	phaseStart        time.Time
	announcement      *announcement
	pulse             []pulsePoint
	watch             []string
	chart             *benchmarkChart
	mu                sync.RWMutex
	cfg               config
	sources           map[string]source
	equities, indices map[string]quote
	breadth           breadth
	vixHistory        []indexPoint
	yieldHistory      []indexPoint
}

type indexPoint struct {
	at    time.Time
	value float64
}

// Use the last observation at or before the target. An old close across a
// publication gap would produce a misleading five- or fifteen-minute change.
func windowChange(history []indexPoint, at time.Time, price float64, window time.Duration) *float64 {
	target := at.Add(-window)
	for i := len(history) - 1; i >= 0; i-- {
		point := history[i]
		if point.at.After(target) {
			continue
		}
		if target.Sub(point.at) > time.Minute || equityTradeDate(point.at) != equityTradeDate(at) {
			return nil
		}
		change := 100 * (price - point.value) / point.value
		return &change
	}
	return nil
}

func newMarket(c config) *market {
	mode := "liquid_listed_stocks"
	if c.universe != nil {
		mode = "configured_symbols"
	}
	return &market{cfg: c, watch: monitoredEquities(c.equities), sources: map[string]source{
		"alpaca": {"starting", ""}, "databento": {"starting", ""}, "breadth": {"starting", ""}, "charts": {"starting", ""}, "sectors": {"starting", ""},
	}, equities: make(map[string]quote), indices: make(map[string]quote),
		breadth: breadth{Universe: mode, UniverseSize: len(c.universe)}}
}

func (m *market) status(name, status, detail string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.statusLocked(name, status, detail)
}

func (m *market) statusLocked(name, status, detail string) {
	next := source{status, detail}
	if m.sources[name] != next {
		m.sources[name] = next
		log.Printf("%s %s %s", name, status, detail)
	}
}

func (m *market) setEquitiesLocked(updates map[string]quote) {
	for _, symbol := range m.watch {
		q, ok := updates[symbol]
		old := m.equities[symbol]
		if ok && (old.Feed != q.Feed || old.AsOf == nil || !q.AsOf.Before(*old.AsOf)) {
			m.equities[symbol] = q
		} else if old.AsOf != nil {
			old.State = "stale"
			m.equities[symbol] = old
		}
	}
}

func (m *market) setIndex(symbol string, price float64, at time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if symbol == "VIX" {
		m.vixBook.add(at, at, price, price)
	}
	if old := m.indices[symbol]; old.AsOf != nil && old.AsOf.After(at) {
		return
	}
	q := quote{Symbol: symbol, Value: &price, AsOf: &at}
	if symbol == "VIX" || symbol == "TNX" {
		h := m.vixHistory
		if symbol == "TNX" {
			h = m.yieldHistory
		}
		cutoff := at.Add(-16 * time.Minute)
		for len(h) > 0 && h[0].at.Before(cutoff) {
			h = h[1:]
		}
		if n := len(h); n > 0 && h[n-1].at.Equal(at) {
			h = h[:n-1]
		}
		q.Change5mPct = windowChange(h, at, price, 5*time.Minute)
		q.Change15mPct = windowChange(h, at, price, 15*time.Minute)
		h = append(h, indexPoint{at, price})
		if symbol == "TNX" {
			m.yieldHistory = h
		} else {
			m.vixHistory = h
		}
	}
	m.indices[symbol] = q
}

func (m *market) setBreadth(b breadth) {
	m.mu.Lock()
	defer m.mu.Unlock()
	b.Universe = m.breadth.Universe
	m.breadth = b
	m.statusLocked("breadth", "ok", "")
}

func freshness(at *time.Time, now time.Time, maxAge time.Duration, status string) string {
	if at == nil {
		return "unavailable"
	}
	if status != "ok" && status != "partial" || at.After(now.Add(5*time.Second)) || now.Sub(*at) > maxAge {
		return "stale"
	}
	return "current"
}

func (m *market) snapshot(now time.Time) dashboard {
	m.mu.Lock()
	defer m.mu.Unlock()
	view := dashboard{Version: 1, HistoryRevision: m.history.revision(), GeneratedAt: now.UTC(), EquityFeed: m.cfg.feed, IndexDataset: indexDataset,
		Sources: make(map[string]source, len(m.sources)), Breadth: m.breadth}
	for k, v := range m.sources {
		view.Sources[k] = v
	}
	view.Session = m.calendar.session(now, m.cfg)
	if seen := m.observedSession; view.Session.Phase == "overnight" && seen.Phase == "overnight" && seen.TradeDate == view.Session.TradeDate {
		view.Session.Feed = seen.Feed
		view.Session.Start = seen.Start
	}
	livePhase := m.live.matches(view.Session)
	readQuote := func(symbol string, prices map[string]quote, src string) quote {
		q := prices[symbol]
		q.Symbol = symbol
		if livePhase && (src == "alpaca" || src == "sectors") {
			tick := m.live.trades[symbol]
			if tick.Price > 0 && (q.Feed != view.Session.Feed || q.AsOf == nil || tick.Time.After(*q.AsOf)) {
				q = equityQuote(symbol, tick.Price, tick.Time, m.live.watch[symbol], view.Session, m.live.day, m.live.prev, now)
				src = "alpaca_stream"
			}
			if book := m.live.quotes[symbol]; book.twoSided() && !book.Time.After(now) {
				q.BidAsk = &bidAsk{book.Bid, book.Ask, book.Time.UTC(), view.Session.Feed,
					freshness(&book.Time, now, min(m.cfg.staleAfter, 2*time.Minute), "ok")}
			}
		}
		if q.Feed != "" && (q.Feed != view.Session.Feed || view.Session.Start != nil && q.AsOf != nil && q.AsOf.Before(*view.Session.Start)) {
			q.State = "stale"
		}
		if q.State != "stale" {
			q.State = freshness(q.AsOf, now, m.cfg.staleAfter, m.sources[src].Status)
		}
		return q
	}
	ordered := func(symbols []string, prices map[string]quote, src string) []quote {
		list := make([]quote, 0, len(symbols))
		for _, symbol := range symbols {
			list = append(list, readQuote(symbol, prices, src))
		}
		return list
	}
	view.Review = m.review
	view.Regime = m.regime
	currentPhase := view.Session.Start != nil && view.Session.Start.Equal(m.phaseStart)
	if !currentPhase || view.Regime.AsOf == nil || now.Sub(*view.Regime.AsOf) > 2*time.Minute {
		if !currentPhase || view.Regime.Quality != "insufficient" {
			view.Regime = waiting(view.Session.Phase, "Waiting for fresh observations for this session.")
		}
		if view.Session.Phase == "closed" {
			view.Regime = waiting("closed", "Review the last session and next opening.")
			view.Regime.Quality = "closed"
		}
	} else if m.announcement != nil && now.Sub(m.announcement.At) < 75*time.Second {
		view.Announcement = m.announcement
	}
	if currentPhase && m.phaseChart != nil && view.Session.Start.Equal(m.phaseChart.Start) {
		view.PhaseChart = m.phaseChart
	}
	if currentPhase && view.Session.Phase == "regular" {
		view.Pulse = append([]pulsePoint(nil), m.pulse...)
	}
	if view.Session.Phase == "overnight" {
		view.EquityFeed = view.Session.Feed
	}
	view.Macro = ordered([]string{"UUP", "GLD", "USO"}, m.equities, "alpaca")
	view.Macro = append(view.Macro, readQuote("TNX", m.indices, "databento"))
	view.BenchmarkChart = m.chart
	if chart := m.chart; chart != nil {
		view.VIXChart = &vixChart{Current: m.vixBook.session(chart.Start, chart.End, now)}
		if p := chart.Prior; p != nil {
			prior := m.vixBook.session(p.Start, p.End, now)
			view.VIXChart.Prior = &prior
		}
	}
	spy := readQuote("SPY", m.equities, "alpaca")
	view.SectorBenchmark = spy
	for _, sector := range sectors {
		q := readQuote(sector.symbol, m.equities, "sectors")
		sq := sectorQuote{quote: q, Name: sector.name}
		if q.State == "current" && spy.State == "current" && q.ChangePct != nil && spy.ChangePct != nil &&
			(marketDate(*q.AsOf) == marketDate(*spy.AsOf) || view.Session.Phase == "overnight" && !q.AsOf.Before(*view.Session.Start) && !spy.AsOf.Before(*view.Session.Start)) && q.AsOf.Sub(*spy.AsOf).Abs() <= 2*time.Minute {
			delta := *q.ChangePct - *spy.ChangePct
			sq.VsSPY = &delta
		}
		view.Sectors = append(view.Sectors, sq)
	}
	view.NasdaqETF = readQuote("ONEQ", m.equities, "alpaca")
	view.Equities = ordered(m.cfg.equities, m.equities, "alpaca")
	view.Indices = ordered(m.cfg.indices, m.indices, "databento")
	breadthSource := m.sources["breadth"].Status
	if livePhase && view.Session.Phase == "regular" {
		if b := m.live.currentBreadth(now, m.cfg.staleAfter); b.AsOf != nil && (view.Breadth.AsOf == nil || !b.AsOf.Before(*view.Breadth.AsOf)) {
			b.Universe = view.Breadth.Universe
			view.Breadth = b
			if m.sources["alpaca_stream"].Status == "ok" {
				breadthSource = "ok"
			}
		}
	}
	view.Breadth.State = freshness(view.Breadth.AsOf, now, m.cfg.staleAfter, breadthSource)
	if m.sources["breadth"].Status == "ok" && view.Session.Phase == "regular" {
		if view.Breadth.Session == view.Session.TradeDate {
			view.Sources["breadth"] = view.Breadth.coverage()
		} else {
			view.Sources["breadth"] = source{"partial", "Waiting for this regular session’s breadth"}
		}
	}
	// Recompute the display using fresh sectors, breadth and macro inputs. Tape and
	// alerts retain their completed-minute clock. All clients share the assessment.
	if livePhase && currentPhase && m.sources["alpaca_stream"].Status == "ok" && m.live.tape.start.Equal(m.phaseStart) {
		if m.live.assessedSecond != now.Unix() || !m.live.assessedThrough.Equal(m.live.tape.through) {
			m.live.assessment = evaluate(view.Session, view, m.live.tape, now)
			m.live.assessedSecond, m.live.assessedThrough = now.Unix(), m.live.tape.through
		}
		view.Regime = m.live.assessment
	}
	return view
}
