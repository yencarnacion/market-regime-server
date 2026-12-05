package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
)

func TestOnDemandHistory(t *testing.T) {
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		switch r.URL.Path {
		case "/v2/stocks/bars":
			if q.Get("symbols") == "SPY" {
				if q.Get("feed") != "boats" {
					t.Error(q)
				}
				fmt.Fprint(w, `{"bars":{"SPY":[{"t":"2026-12-07T01:04:00Z","c":100.5}]}}`)
				return
			}
			if q.Get("symbols") != "TQQQ" || q.Get("feed") != "sip" || q.Get("start") != "2026-11-01T04:00:00Z" || q.Get("end") != "2026-11-02T04:59:59.999999999Z" || q.Get("page_token") != "first" || r.Header.Get("APCA-API-KEY-ID") != "test-key" {
				t.Error(q)
			}
			fmt.Fprint(w, `{"bars":{"TQQQ":[{"t":"2026-11-01T14:30:00Z","v":70,"vw":12.25}]},"next_page_token":"second"}`)
		case "/v2/calendar":
			fmt.Fprint(w, `[{"date":"2026-11-27","open":"09:30","close":"13:00"}]`)
		case "/index":
			if q.Get("schema") != "ohlcv-1m" || q.Get("limit") != "2" {
				t.Error(q)
			}
			for _, stamp := range []string{"1796135400000000000", "1796135460000000000"} {
				fmt.Fprintf(w, `{"hd":{"ts_event":"%s"},"open":"15000000000","high":"15100000000","low":"14900000000","close":"15000000000"}`+"\n", stamp)
			}
		}
	}))
	defer provider.Close()
	c := testConfig()
	c.dbKey = "test-index"
	research := &researchAPI{cfg: c, client: provider.Client(), account: provider.URL, stocks: provider.URL, indices: provider.URL + "/index", slots: make(chan struct{}, 1)}
	h := (&api{market: newMarket(c), research: research}).handler()
	get := func(q string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", dashboardPath+"?"+q, nil))
		return w
	}
	w := get("history=bars&symbol=tqqq&start=2026-11-01&end=2026-11-01&page_token=first")
	var p researchPage
	if json.Unmarshal(w.Body.Bytes(), &p) != nil || w.Code != 200 || len(p.Bars) != 1 || p.Symbol != "TQQQ" || p.Next != "second" {
		t.Fatal(w.Code, w.Body)
	}
	w = get("history=bars&symbol=SPY&feed=overnight&start=2026-12-07T01:00:00Z&end=2026-12-07T02:00:00Z")
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &p) != nil || p.Feed != "boats" || len(p.Bars) != 1 {
		t.Fatal(w.Code, w.Body)
	}
	w = get("history=calendar&start=2026-11-27&end=2026-11-27")
	if w.Code != 200 || !json.Valid(w.Body.Bytes()) {
		t.Fatal(w.Body)
	}
	w = get("history=bars&source=databento&symbol=VIX&start=2026-12-01&end=2026-12-01&limit=1")
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &p) != nil || len(p.Bars) != 1 || p.Next != "2026-12-01T14:31:00Z" {
		t.Fatal(w.Code, w.Body)
	}
	for _, q := range []string{"history=bars&symbol=SPY", "history=bars&symbol=" + url.QueryEscape("A,B") + "&start=2026-10-01&end=2026-10-02", "history=calendar&start=garbage"} {
		if w := get(q); w.Code != 400 {
			t.Fatal(w.Code, w.Body)
		}
	}
	research.slots <- struct{}{}
	if w := get("history=bars"); w.Code != 429 {
		t.Fatal(w.Code)
	}
}
