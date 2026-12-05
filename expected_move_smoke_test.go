package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// Deliberately opt in: this reads real OPRA data within the configured opening
// budget. Reusing the same directory exercises the persistent daily cost ledger.
func TestHistoricalExpectedMoveSmoke(t *testing.T) {
	dir := os.Getenv("MOVE_SMOKE_STATE_DIR")
	if dir == "" {
		t.Skip("set MOVE_SMOKE_STATE_DIR for the read-only provider smoke test")
	}
	c, err := readConfig()
	if err != nil {
		t.Fatal(err)
	}
	c.statePath = filepath.Join(dir, "session.json")
	acct := "https://paper-api.alpaca.markets"
	if c.account == "live" {
		acct = "https://api.alpaca.markets"
	}
	request := func(at time.Time) moveResponse {
		m := newMarket(c)
		a := alpaca{cfg: c, accountURL: acct, dataURL: "https://data.alpaca.markets", client: &http.Client{Timeout: 12 * time.Second}}
		moves := newMoveService(m, &a)
		server := api{market: m, ctx: context.Background(), moves: moves}
		w := httptest.NewRecorder()
		server.handler().ServeHTTP(w, httptest.NewRequest("GET", dashboardPath+"?view=expected-move&symbol=SPY&as_of="+url.QueryEscape(at.Format(time.RFC3339)), nil))
		var reply moveResponse
		if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &reply) != nil {
			t.Fatalf("HTTP %d %s", w.Code, w.Body.String())
		}
		return reply
	}
	before := request(ny("2026-12-04 09:30"))
	if before.Opening != nil || before.Remaining != nil {
		t.Fatal("future reading visible at the bell")
	}
	later := request(ny("2026-12-04 12:00"))
	if later.Opening == nil {
		t.Fatalf("historical opening missing: %+v", later)
	}
	b, err := os.ReadFile(filepath.Join(dir, "expected-moves", "SPY", "2026-12-04.opening.json"))
	if err != nil {
		t.Fatal(err)
	}
	var ledger openingLedger
	if json.Unmarshal(b, &ledger) != nil || ledger.Sample == nil || ledger.Spent > 0.01 {
		t.Fatal("invalid opening ledger")
	}
	atOpen := request(ledger.Sample.At)
	if atOpen.Remaining == nil || atOpen.Remaining.Dollars != later.Opening.Dollars || atOpen.Opening.Low != later.Opening.Low {
		t.Fatal("restart/as-of mismatch")
	}
	if request(ledger.Sample.At.Add(-time.Second)).Opening != nil {
		t.Fatal("backfilled opening leaked early")
	}
	again, err := os.ReadFile(filepath.Join(dir, "expected-moves", "SPY", "2026-12-04.opening.json"))
	if err != nil || string(again) != string(b) {
		t.Fatal("cache hit changed cost ledger")
	}
	t.Logf("SPY %s, as of %s ET, spot %.3f, ATM %.2f, move %.4f (%.3f%%), range %.4f–%.4f, estimated USD %.8f", later.Date, ledger.Sample.At.In(marketZone).Format("15:04:05"), later.Opening.Spot, later.Opening.ATM, later.Opening.Dollars, later.Opening.Percent, later.Opening.Low, later.Opening.High, ledger.Spent)
}
