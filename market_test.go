package main

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func testConfig() config {
	return config{keyID: "test-key", secret: "test-secret", equities: []string{"SPY"}, indices: []string{"VIX", "RVX"}, feed: "sip", limit: 2, staleAfter: 2 * time.Minute}
}

func TestAlpacaToClient(t *testing.T) {
	// The prior session is the early close after Thanksgiving, three calendar days earlier.
	at := time.Date(2026, 11, 30, 15, 0, 0, 0, time.UTC)
	previous := time.Date(2026, 11, 27, 5, 0, 0, 0, time.UTC)
	day := time.Date(2026, 11, 30, 5, 0, 0, 0, time.UTC)
	stockAt := func(price float64, volume int64) stock {
		s := stock{Daily: bar{Time: day, VWAP: 10, Volume: 50}, Previous: bar{Time: previous, Close: 10, VWAP: 10, Volume: volume}}
		s.Trade.Price, s.Trade.Time = price, at
		return s
	}
	stocks := map[string]stock{"SPY": stockAt(12, 100), "A": stockAt(12, 30), "B": stockAt(9, 20), "C": stockAt(10, 1)}
	requestCount := 0
	failBreadth := false
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("APCA-API-KEY-ID") != "test-key" || r.Header.Get("APCA-API-SECRET-KEY") != "test-secret" {
			t.Error("missing authentication")
		}
		switch r.URL.Path {
		case "/v2/calendar":
			fmt.Fprint(w, `[{"date":"2026-11-30","open":"09:30","close":"16:00"}]`)
		case "/v2/stocks/bars":
			fmt.Fprint(w, `{"bars":{"SPY":[{"t":"2026-11-30T14:30:00Z","c":11}]},"next_page_token":null}`)
		case "/v2/assets":
			if r.URL.Query().Get("asset_class") != "us_equity" || r.URL.Query().Get("status") != "active" {
				t.Error("wrong assets filter")
			}
			requestCount++
			fmt.Fprint(w, `[{"symbol":"C","name":"C Ordinary Shares","exchange":"NYSE","tradable":true},{"symbol":"A","name":"A Common Stock","exchange":"NASDAQ","tradable":true},{"symbol":"B","name":"B Common Stock","exchange":"AMEX","tradable":true},{"symbol":"XYZ","name":"XYZ ETF","exchange":"NYSE","tradable":true}]`)
		case "/v2/stocks/snapshots":
			q := r.URL.Query()
			if q.Get("feed") != "sip" {
				t.Error("incorrect feed")
			}
			syms := strings.Split(q.Get("symbols"), ",")
			if slices.Contains(syms, "XYZ") {
				t.Error("ETF leaked into breadth universe")
			}
			if failBreadth && slices.Contains(syms, "B") {
				w.WriteHeader(429)
				return
			}
			out := make(map[string]stock)
			for _, s := range syms {
				if v, ok := stocks[s]; ok {
					out[s] = v
				}
			}
			json.NewEncoder(w).Encode(out)
		default:
			t.Errorf("unexpected URL %s", r.URL.Path)
			w.WriteHeader(404)
		}
	}))
	defer upstream.Close()
	c := testConfig()
	a := alpaca{cfg: c, client: upstream.Client(), dataURL: upstream.URL, accountURL: upstream.URL}
	m := newMarket(c)
	a.pollAt(context.Background(), m, at)
	got := m.snapshot(at.Add(time.Second))
	b := got.Breadth
	if b.UniverseSize != 2 || b.Advancing != 1 || b.Declining != 1 || b.ComparedToClose != 2 || b.AboveVWAPPct == nil || *b.AboveVWAPPct != 50 || b.State != "current" || b.Session != "2026-11-30" {
		t.Fatalf("breadth: %+v", b)
	}
	if q := got.Equities[0]; q.ChangePct == nil || *q.ChangePct != 20 || q.State != "current" {
		t.Fatalf("quote: %+v", q)
	}
	delete(stocks, "B")
	a.pollAt(context.Background(), m, at)
	got = m.snapshot(at)
	b = got.Breadth
	if requestCount != 1 || b.UniverseSize != 2 || b.ComparedToClose != 1 || b.ComparedToVWAP != 1 || got.Sources["breadth"].Status != "partial" {
		t.Fatalf("membership or coverage changed: %+v", b)
	}
	failBreadth = true
	a.pollAt(context.Background(), m, at)
	got = m.snapshot(at.Add(time.Second))
	if got.Breadth.State != "stale" || got.Breadth.Advancing != 1 || got.Sources["breadth"].Status != "error" || got.Equities[0].State != "current" {
		t.Fatalf("failed sweep: %+v", got)
	}
	if m.snapshot(at.Add(time.Hour)).Equities[0].State != "stale" {
		t.Fatal("aged equity marked current")
	}
}

func TestBreadthSessionAndIndependentDenominators(t *testing.T) {
	day := time.Date(2026, 7, 6, 4, 0, 0, 0, time.UTC)
	prev := day.AddDate(0, 0, -4)
	beforeOpen := stock{Daily: bar{Time: prev, Close: 20, Volume: 1, VWAP: 20}, Previous: bar{Time: prev.AddDate(0, 0, -1), Close: 40}}
	beforeOpen.Trade.Price, beforeOpen.Trade.Time = 20, day.Add(9*time.Hour)
	session, prior := sessionDates(beforeOpen)
	if session != "2026-07-06" || prior != "2026-07-02" {
		t.Fatal(session, prior)
	}
	ipo := stock{Daily: bar{Time: day, VWAP: 10, Volume: 7}}
	ipo.Trade.Price, ipo.Trade.Time = 11, day.Add(10*time.Hour)
	old := ipo
	old.Trade.Time = prev
	open, close := ny(session+" 09:30"), ny(session+" 16:00")
	core := sessionInfo{TradeDate: session, Start: &open, End: &close}
	noVWAP := beforeOpen
	noVWAP.Trade.Time = open
	b := calculateBreadth(map[string]stock{"A": beforeOpen, "B": ipo, "C": old, "D": noVWAP}, []string{"A", "B", "C", "D"}, core, prior)
	if b.Unchanged != 1 || b.ComparedToClose != 1 || b.ComparedToVWAP != 1 || b.AboveVWAP != 1 || *b.AboveVWAPPct != 100 || b.UniverseSize != 4 || b.awaitingPrint != 2 {
		t.Fatalf("breadth: %+v", b)
	}
	b = calculateBreadth(nil, []string{"A"}, core, prior)
	if b.AboveVWAPPct != nil || b.AsOf != nil {
		t.Fatal("fabricated data for empty universe")
	}
}

func TestBreadthCoverage(t *testing.T) {
	for _, tt := range []struct {
		name                        string
		size, close, vwap, awaiting int
		state, want                 string
	}{
		{"Ethan December 3", 3000, 2948, 2948, 52, "current", "ok"},
		{"at coverage floor", 20, 19, 19, 1, "current", "ok"},
		{"below floor", 100, 94, 94, 6, "current", "partial"},
		{"missing snapshot", 3000, 2999, 2999, 0, "current", "partial"},
		{"missing prior close", 3000, 2999, 3000, 0, "current", "partial"},
		{"missing VWAP", 3000, 3000, 2999, 0, "current", "partial"},
		{"no prints yet", 3000, 0, 0, 3000, "unavailable", "partial"},
		{"empty", 0, 0, 0, 0, "unavailable", "partial"},
		{"stale", 3000, 3000, 3000, 0, "stale", "partial"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			b := breadth{UniverseSize: tt.size, ComparedToClose: tt.close, ComparedToVWAP: tt.vwap, awaitingPrint: tt.awaiting, State: tt.state}
			s := b.coverage()
			if s.Status != tt.want || !strings.Contains(s.Detail, fmt.Sprintf("A/D %d/%d", tt.close, tt.size)) ||
				!strings.Contains(s.Detail, fmt.Sprintf("VWAP %d/%d", tt.vwap, tt.size)) {
				t.Fatal(s)
			}
		})
	}
}

func TestDatabentoWireToDashboard(t *testing.T) {
	c := testConfig()
	m := newMarket(c)
	server, client := net.Pipe()
	defer server.Close()
	d := databento{key: strings.Repeat("x", 32), symbols: c.indices, dial: func(_ context.Context, network, addr string) (net.Conn, error) {
		if network != "tcp" || addr != indexGateway {
			t.Error("wrong gateway")
		}
		return client, nil
	}}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	complete := make(chan error, 1)
	go func() { complete <- d.session(ctx, m) }()
	server.SetDeadline(time.Now().Add(5 * time.Second))
	io.WriteString(server, "lsg_version=0.2.0\ncram=sample-challenge\n")
	sc := bufio.NewScanner(server)
	auth, err := readLine(sc)
	expect := fmt.Sprintf("%x-xxxxx", sha256.Sum256([]byte("sample-challenge|"+d.key)))
	if err != nil || field(auth, "auth") != expect || field(auth, "dataset") != "DBIX.CORE" || field(auth, "encoding") != "json" || strings.Contains(auth, d.key) {
		t.Fatal("invalid challenge response")
	}
	io.WriteString(server, "success=1|session_id=1\n")
	sub, _ := readLine(sc)
	start, _ := readLine(sc)
	if field(sub, "schema") != "trades" || field(sub, "symbols") != "VIX,RVX" || field(sub, "start") != "0" || start != "start_session=1" {
		t.Fatal(sub, start)
	}
	at := time.Date(2026, 11, 30, 15, 30, 0, 0, time.UTC)
	fmt.Fprintln(server, `{"hd":{"rtype":22,"instrument_id":72},"stype_in_symbol":"VIX","stype_out_symbol":"VIX"}`)
	fmt.Fprintln(server, `{"hd":{"rtype":21},"code":4,"err":"unresolvable symbol"}`)
	send := func(id int, at time.Time, price string) {
		fmt.Fprintf(server, "{\"hd\":{\"rtype\":0,\"instrument_id\":%d,\"ts_event\":\"%d\"},\"price\":\"%s\"}\n", id, at.UnixNano(), price)
	}
	send(72, at.Add(-15*time.Minute), "20000000000")
	send(72, at.Add(-5*time.Minute), "22000000000")
	send(72, at, "24200000000")
	send(72, at.Add(-time.Hour), "10000000000")
	send(72, at.Add(time.Second), "9223372036854775807")
	send(99, at, "999000000000")
	if q := m.snapshot(at).Indices[0]; q.State != "stale" {
		t.Fatal("replayed observation marked current")
	}
	fmt.Fprintln(server, `{"hd":{"rtype":23},"code":3,"msg":"Replay completed"}`)
	fmt.Fprintln(server, `{"hd":{"rtype":23},"msg":"Heartbeat"}`)
	server.Close()
	if err := <-complete; !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrClosedPipe) {
		t.Fatal(err)
	}
	v := m.snapshot(at)
	q := v.Indices[0]
	if q.Value == nil || *q.Value != 24.2 || !q.AsOf.Equal(at) || q.State != "current" || q.Change5mPct == nil || *q.Change5mPct < 9.99 || q.Change15mPct == nil || *q.Change15mPct < 20.99 {
		t.Fatalf("VIX: %+v", q)
	}
	if v.Sources["databento"].Status != "partial" || v.Indices[1].Value != nil {
		t.Fatalf("missing index: %+v", v)
	}
	m.status("databento", "error", "disconnected")
	if m.snapshot(at).Indices[0].State != "stale" {
		t.Fatal("disconnected index looks current")
	}
	m.setIndex("VIX", 23, at.Add(2*time.Hour))
	if m.snapshot(at.Add(2 * time.Hour)).Indices[0].Change15mPct != nil {
		t.Fatal("window crossed a publication gap")
	}
}

// http.Server calls Accept serially. Its first connection is an unbuffered
// net.Pipe so a client that stops reading really does block its server writer.
type listenerWithFirstConn struct {
	net.Listener
	first net.Conn
}

func (l *listenerWithFirstConn) Accept() (net.Conn, error) {
	if l.first != nil {
		c := l.first
		l.first = nil
		return c, nil
	}
	return l.Listener.Accept()
}

func TestSharedHTTPAndWebSocket(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	m := newMarket(testConfig())
	m.status("databento", "ok", "")
	m.setIndex("VIX", 18, time.Now().UTC())
	open := time.Date(2026, 11, 30, 14, 30, 0, 0, time.UTC)
	priorOpen := open.AddDate(0, 0, -3)
	symbols := []string{"SPY", "QQQ", "IWM", "DIA"}
	end := open.Add(390 * time.Minute)
	priorEnd := priorOpen.Add(210 * time.Minute)
	chart := &benchmarkChart{Start: open, Through: end, End: end, Closes: minuteSlots(symbols, open, end),
		Prior: &priorSession{Start: priorOpen, End: priorEnd, Closes: minuteSlots(symbols, priorOpen, priorEnd)}}
	level := 101.0
	for _, days := range []map[string][]*float64{chart.Prior.Closes, chart.Closes} {
		for _, bars := range days {
			for i := range bars {
				bars[i] = &level
			}
		}
	}
	m.setChart(chart)
	api := api{market: m, ctx: ctx}
	serverEnd, clientEnd := net.Pipe()
	defer serverEnd.Close()
	defer clientEnd.Close()
	host := httptest.NewUnstartedServer(api.handler())
	host.Listener = &listenerWithFirstConn{Listener: host.Listener, first: serverEnd}
	host.Start()
	defer host.Close()
	host.Client().Timeout = 5 * time.Second
	wsURL := "ws" + strings.TrimPrefix(host.URL, "http") + dashboardPath
	dial := func(d *websocket.Dialer) *websocket.Conn {
		t.Helper()
		conn, _, err := d.Dial(wsURL, nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { conn.Close() })
		return conn
	}
	stalled := dial(&websocket.Dialer{
		HandshakeTimeout: 5 * time.Second,
		NetDialContext:   func(context.Context, string, string) (net.Conn, error) { return clientEnd, nil },
	})
	// Leave the first client's initial snapshot unread while the TCP clients work.
	var clients [7]*websocket.Conn
	for i := range clients {
		clients[i] = dial(websocket.DefaultDialer)
	}
	expectVIX := func(conn *websocket.Conn, want float64) {
		t.Helper()
		conn.SetReadDeadline(time.Now().Add(5 * time.Second))
		for {
			var frame dashboard
			if err := conn.ReadJSON(&frame); err != nil {
				t.Fatalf("waiting for VIX %v: %v", want, err)
			}
			if frame.BenchmarkChart == nil || frame.BenchmarkChart.Prior == nil || len(frame.BenchmarkChart.Prior.Closes["QQQ"]) != 210 ||
				len(frame.BenchmarkChart.Closes["SPY"]) != 390 || len(frame.Sectors) != 11 {
				t.Fatal("incomplete chart or sectors in client frame")
			}
			if len(frame.Indices) > 0 && frame.Indices[0].Symbol == "VIX" && frame.Indices[0].Value != nil && *frame.Indices[0].Value == want {
				return
			}
		}
	}
	for _, conn := range clients {
		expectVIX(conn, 18)
	}
	for _, path := range []string{"/.env", "/", "/api/v1/market/unknown"} {
		resp, err := host.Client().Get(host.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != 404 {
			t.Fatalf("unexpected route %s: %d", path, resp.StatusCode)
		}
	}
	clients[0].Close()
	m.setIndex("VIX", 19, time.Now().UTC())
	clients[0] = dial(websocket.DefaultDialer)
	t.Run("HTTP clients", func(t *testing.T) {
		for i := 0; i < 4; i++ {
			t.Run(fmt.Sprintf("client-%d", i), func(t *testing.T) {
				t.Parallel()
				resp, err := host.Client().Get(host.URL + dashboardPath)
				if err != nil {
					t.Fatal(err)
				}
				defer resp.Body.Close()
				body, err := io.ReadAll(resp.Body)
				if err != nil || resp.StatusCode != 200 || !strings.Contains(string(body), `"value":19`) || strings.Contains(string(body), "test-secret") {
					t.Fatalf("unexpected snapshot (%d): %s, %v", resp.StatusCode, body, err)
				}
			})
		}
	})
	for _, conn := range clients {
		expectVIX(conn, 19)
	}
	stalled.Close()
	cancel()
	for _, conn := range clients {
		conn.SetReadDeadline(time.Now().Add(5 * time.Second))
		// On a busy test runner a pre-shutdown frame may already be buffered.
		for {
			_, _, err := conn.ReadMessage()
			if websocket.IsCloseError(err, websocket.CloseGoingAway) {
				break
			}
			if err != nil {
				t.Fatalf("shutdown: %v", err)
			}
		}
	}
	api.streams.Wait()
}

func TestCancelIdleGateway(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	gateway, client := net.Pipe()
	defer gateway.Close()
	started := make(chan struct{})
	d := databento{key: strings.Repeat("x", 32), dial: func(context.Context, string, string) (net.Conn, error) {
		close(started)
		return client, nil
	}}
	done := make(chan error, 1)
	go func() { done <- d.session(ctx, newMarket(testConfig())) }()
	<-started
	cancel()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("expected the idle gateway read to end")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("shutdown left a blocked provider reader")
	}
}
