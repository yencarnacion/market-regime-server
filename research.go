package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Research requests have their own concurrency budget and never take the live market lock.
type researchAPI struct {
	cfg                      config
	client                   *http.Client
	account, stocks, indices string
	slots                    chan struct{}
}

type researchError struct {
	code    int
	message string
}

func (e researchError) Error() string { return e.message }
func bad(message string) error        { return researchError{400, message} }

func (s *researchAPI) upstream(r *http.Request, endpoint string, q url.Values, index bool) (*http.Response, error) {
	req, err := http.NewRequestWithContext(r.Context(), "GET", endpoint+"?"+q.Encode(), nil)
	if err != nil {
		return nil, err
	}
	if index {
		if s.cfg.dbKey == "" {
			return nil, researchError{503, "Databento is unconfigured"}
		}
		req.SetBasicAuth(s.cfg.dbKey, "")
	} else {
		if s.cfg.keyID == "" || s.cfg.secret == "" {
			return nil, researchError{503, "Alpaca is unconfigured"}
		}
		req.Header.Set("APCA-API-KEY-ID", s.cfg.keyID)
		req.Header.Set("APCA-API-SECRET-KEY", s.cfg.secret)
	}
	res, err := s.client.Do(req)
	if err != nil {
		return nil, researchError{502, "Historical provider connection failed"}
	}
	if res.StatusCode != 200 {
		res.Body.Close()
		code := res.StatusCode
		if code == 401 || code >= 500 {
			code = 502
		}
		return nil, researchError{code, fmt.Sprintf("Historical provider returned HTTP %d", res.StatusCode)}
	}
	return res, nil
}

func (s *researchAPI) serve(w http.ResponseWriter, r *http.Request) {
	if s == nil {
		http.Error(w, "Historical provider unavailable", 503)
		return
	}
	select {
	case s.slots <- struct{}{}:
		defer func() { <-s.slots }()
	default:
		w.Header().Set("Retry-After", "2")
		http.Error(w, "Historical readers busy", 429)
		return
	}
	_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(50 * time.Second))
	q := r.URL.Query()
	var result any
	var err error
	if q.Get("history") == "calendar" {
		result, err = s.calendar(r, q)
	} else {
		result, err = s.bars(r, q)
	}
	if err != nil {
		code := 502
		var e researchError
		if errors.As(err, &e) {
			code = e.code
		}
		if code == 429 {
			w.Header().Set("Retry-After", "2")
		}
		w.WriteHeader(code)
		_ = json.NewEncoder(w).Encode(map[string]string{"error": err.Error()})
		return
	}
	_ = json.NewEncoder(w).Encode(result)
}
func (s *researchAPI) calendar(r *http.Request, q url.Values) (any, error) {
	from, e1 := time.Parse(time.DateOnly, q.Get("start"))
	until, e2 := time.Parse(time.DateOnly, q.Get("end"))
	if e1 != nil || e2 != nil || until.Before(from) {
		return nil, bad("calendar requires ordered start and end dates (YYYY-MM-DD)")
	}
	res, err := s.upstream(r, s.account+"/v2/calendar", url.Values{"start": {q.Get("start")}, "end": {q.Get("end")}}, false)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	var days []struct {
		Date  string `json:"date"`
		Open  string `json:"open"`
		Close string `json:"close"`
	}
	if err = json.NewDecoder(io.LimitReader(res.Body, 8<<20)).Decode(&days); err != nil {
		return nil, errors.New("Invalid exchange calendar response")
	}
	return map[string]any{"version": 1, "time_zone": "America/New_York", "sessions": days}, nil
}

func rangeBound(value string, end bool) (time.Time, error) {
	if d, err := time.ParseInLocation(time.DateOnly, value, marketZone); err == nil {
		if end {
			d = d.AddDate(0, 0, 1)
		}
		return d.UTC(), nil
	}
	t, err := time.Parse(time.RFC3339Nano, value)
	return t.UTC(), err
}

var barTimeframe = regexp.MustCompile(`^([1-9]|[1-5][0-9])Min$|^([1-9]|1[0-9]|2[0-3])Hour$|^1(Day|Week|Month)$|^(2|3|4|6|12)Month$`)

type researchPage struct {
	Version    int               `json:"version"`
	Symbol     string            `json:"symbol"`
	Source     string            `json:"source"`
	Feed       string            `json:"feed"`
	Timeframe  string            `json:"timeframe"`
	Adjustment string            `json:"adjustment"`
	Bars       []json.RawMessage `json:"bars"`
	Next       string            `json:"next_page_token,omitempty"`
}

func (s *researchAPI) bars(r *http.Request, q url.Values) (any, error) {
	start, e1 := rangeBound(q.Get("start"), false)
	end, e2 := rangeBound(q.Get("end"), true)
	if e1 != nil || e2 != nil || !end.After(start) {
		return nil, bad("bars require start before end, as ISO dates or RFC3339 instants")
	}
	p := researchPage{Version: 1, Symbol: strings.ToUpper(strings.TrimSpace(q.Get("symbol"))), Source: q.Get("source"),
		Feed: q.Get("feed"), Timeframe: q.Get("timeframe"), Adjustment: q.Get("adjustment"), Bars: []json.RawMessage{}}
	if !symbolPattern.MatchString(p.Symbol) {
		return nil, bad("one valid symbol is required")
	}
	if p.Source == "" {
		p.Source = "alpaca"
	}
	if p.Timeframe == "" {
		p.Timeframe = "1Min"
	}
	if p.Adjustment == "" {
		p.Adjustment = "raw"
	}
	limit := 10000
	if raw := q.Get("limit"); raw != "" {
		var err error
		limit, err = strconv.Atoi(raw)
		if err != nil || limit < 1 || limit > 10000 {
			return nil, bad("limit must be 1 through 10000")
		}
	}
	if p.Source == "databento" {
		if p.Feed != "" && p.Feed != indexDataset || p.Adjustment != "raw" {
			return nil, bad("index history uses DBIX.CORE and raw prices")
		}
		p.Feed = indexDataset
		return s.indexBars(r, p, start, end, limit, q.Get("page_token"))
	}
	if p.Source != "alpaca" {
		return nil, bad("source must be alpaca or databento")
	}
	if p.Feed == "" {
		p.Feed = s.cfg.feed
	}
	// Alpaca's indicative feed only supports latest data. Its historical bars
	// are served under BOATS, with recency controlled by the account entitlement.
	if p.Feed == "overnight" {
		p.Feed = "boats"
	}
	if !slices.Contains([]string{"sip", "iex", "boats"}, p.Feed) || !barTimeframe.MatchString(p.Timeframe) ||
		!slices.Contains([]string{"raw", "split", "dividend", "spin-off", "all"}, p.Adjustment) {
		return nil, bad("unsupported stock feed, timeframe or adjustment")
	}
	params := url.Values{"symbols": {p.Symbol}, "feed": {p.Feed}, "timeframe": {p.Timeframe}, "adjustment": {p.Adjustment}, "limit": {strconv.Itoa(limit)},
		"sort": {"asc"}, "start": {start.Format(time.RFC3339Nano)}, "end": {end.Add(-time.Nanosecond).Format(time.RFC3339Nano)}}
	if token := q.Get("page_token"); token != "" {
		params.Set("page_token", token)
	}
	res, err := s.upstream(r, s.stocks+"/v2/stocks/bars", params, false)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	var page struct {
		Bars map[string][]json.RawMessage `json:"bars"`
		Next string                       `json:"next_page_token"`
	}
	if err = json.NewDecoder(io.LimitReader(res.Body, 16<<20)).Decode(&page); err != nil {
		return nil, errors.New("Invalid stock bars response")
	}
	if rows := page.Bars[p.Symbol]; len(rows) > 0 {
		p.Bars = rows
	}
	p.Next = page.Next
	return p, nil
}

func (s *researchAPI) indexBars(r *http.Request, p researchPage, start, end time.Time, limit int, token string) (any, error) {
	schema := map[string]string{"1Min": "ohlcv-1m", "1Hour": "ohlcv-1h", "1Day": "ohlcv-1d", "1Sec": "ohlcv-1s"}[p.Timeframe]
	if schema == "" {
		return nil, bad("index timeframe must be 1Sec, 1Min, 1Hour or 1Day")
	}
	if token != "" {
		cursor, err := time.Parse(time.RFC3339Nano, token)
		if err != nil || cursor.Before(start) || !cursor.Before(end) {
			return nil, bad("invalid index page token")
		}
		start = cursor
	}
	q := url.Values{"dataset": {p.Feed}, "symbols": {p.Symbol}, "schema": {schema}, "encoding": {"json"}, "pretty_ts": {"false"}, "pretty_px": {"false"},
		"start": {start.Format(time.RFC3339Nano)}, "end": {end.Format(time.RFC3339Nano)}, "limit": {strconv.Itoa(limit + 1)}}
	res, err := s.upstream(r, s.indices, q, true)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	dec := json.NewDecoder(io.LimitReader(res.Body, 16<<20))
	var previous time.Time
	for {
		var row struct {
			HD struct {
				At json.Number `json:"ts_event"`
			} `json:"hd"`
			Open, High, Low, Close json.Number
		}
		err = dec.Decode(&row)
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, errors.New("Invalid index bars response")
		}
		ns, err := row.HD.At.Int64()
		at := time.Unix(0, ns).UTC()
		if err != nil || at.Before(start) || !at.Before(end) || !at.After(previous) {
			return nil, errors.New("Invalid historical index timestamp")
		}
		if len(p.Bars) == limit {
			p.Next = at.Format(time.RFC3339Nano)
			break
		}
		b := map[string]any{"t": at}
		for k, num := range map[string]json.Number{"o": row.Open, "h": row.High, "l": row.Low, "c": row.Close} {
			n, err := num.Int64()
			if err != nil || n == 1<<63-1 {
				return nil, errors.New("Invalid historical index price")
			}
			b[k] = float64(n) / 1e9
		}
		raw, err := json.Marshal(b)
		if err != nil {
			return nil, err
		}
		p.Bars = append(p.Bars, raw)
		previous = at
	}
	return p, nil
}
