package main

import (
	"errors"
	"fmt"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/joho/godotenv"
)

type config struct {
	openingBudget                             float64
	addr, account, feed, keyID, secret, dbKey string
	equities, indices, universe               []string
	nightFeed, statePath                      string
	limit                                     int
	refresh, staleAfter                       time.Duration
}

var symbolPattern = regexp.MustCompile(`^[A-Z0-9][A-Z0-9.-]{0,19}$`)

func parseSymbols(value string) ([]string, error) {
	var result []string
	seen := make(map[string]bool)
	for _, item := range strings.Split(value, ",") {
		symbol := strings.ToUpper(strings.TrimSpace(item))
		if !symbolPattern.MatchString(symbol) {
			return nil, errors.New("expected comma-separated ticker symbols")
		}
		if !seen[symbol] {
			result = append(result, symbol)
			seen[symbol] = true
		}
	}
	return result, nil
}

func setting(key, fallback string) string {
	if s := strings.TrimSpace(os.Getenv(key)); s != "" {
		return s
	}
	return fallback
}

func readConfig() (config, error) {
	if err := godotenv.Load(".env"); err != nil && !os.IsNotExist(err) {
		// Parser errors may include the contents of the offending line.
		return config{}, errors.New("could not read .env; check its permissions and KEY=value syntax")
	}
	c := config{
		addr:    setting("LISTEN_ADDR", ":8080"),
		account: setting("ALPACA_ACCOUNT", "paper"),
		feed:    setting("ALPACA_FEED", "sip"),
		keyID:   setting("APCA_API_KEY_ID", ""), secret: setting("APCA_API_SECRET_KEY", ""),
		dbKey: setting("DATABENTO_API_KEY", ""),
	}
	defaultNight := "auto"
	if c.feed == "iex" {
		defaultNight = "overnight"
	}
	c.nightFeed = setting("ALPACA_OVERNIGHT_FEED", defaultNight)
	if c.nightFeed != "auto" && c.nightFeed != "boats" && c.nightFeed != "overnight" && c.nightFeed != "sip" {
		return c, errors.New("ALPACA_OVERNIGHT_FEED must be auto, boats, overnight or sip")
	}
	c.statePath = setting("SESSION_STATE_PATH", "state/session.json")
	if c.account != "paper" && c.account != "live" {
		return c, errors.New("ALPACA_ACCOUNT must be paper or live")
	}
	if c.feed != "sip" && c.feed != "iex" {
		return c, errors.New("ALPACA_FEED must be sip or iex")
	}
	for _, v := range []struct {
		key, fallback string
		dest          *[]string
	}{
		{"EQUITY_SYMBOLS", "SPY,QQQ,IWM,DIA", &c.equities},
		{"INDEX_SYMBOLS", "VIX,SPX,RUT,VIX1D,VIX9D,VIX3M,VVIX,VXN,RVX,SKEW", &c.indices},
	} {
		list, err := parseSymbols(setting(v.key, v.fallback))
		if err != nil {
			return c, fmt.Errorf("%s: %w", v.key, err)
		}
		*v.dest = list
	}
	if s := setting("BREADTH_SYMBOLS", "auto"); !strings.EqualFold(s, "auto") {
		list, err := parseSymbols(s)
		if err != nil {
			return c, fmt.Errorf("BREADTH_SYMBOLS: %w", err)
		}
		c.universe = list
	}
	var err error
	c.limit, err = strconv.Atoi(setting("BREADTH_LIMIT", "3000"))
	if err != nil || c.limit < 1 || c.limit > 20000 {
		return c, errors.New("BREADTH_LIMIT must be between 1 and 20000")
	}
	c.refresh, err = time.ParseDuration(setting("EQUITY_REFRESH", "30s"))
	if err != nil || c.refresh < 5*time.Second || c.refresh > time.Hour {
		return c, errors.New("EQUITY_REFRESH must be between 5s and 1h")
	}
	c.staleAfter, err = time.ParseDuration(setting("STALE_AFTER", "2m"))
	if err != nil || c.staleAfter < c.refresh {
		return c, errors.New("STALE_AFTER must be at least EQUITY_REFRESH")
	}
	c.openingBudget, err = strconv.ParseFloat(setting("EXPECTED_MOVE_OPENING_BUDGET_USD", "0.01"), 64)
	if err != nil || !(c.openingBudget >= 0 && c.openingBudget <= 0.01) {
		return c, errors.New("opening budget must be 0 through 0.01 USD")
	}
	return c, nil
}
