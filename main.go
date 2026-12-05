package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"slices"
	"sync"
	"syscall"
	"time"
)

func pause(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

func logListener(addr net.Addr) {
	log.Printf("Listening on %s. Press Ctrl-C to stop.", addr)
	host, port, err := net.SplitHostPort(addr.String())
	if err != nil {
		return
	}
	if ip := net.ParseIP(host); ip != nil && !ip.IsUnspecified() {
		log.Printf("Client URL: http://%s%s", addr, dashboardPath)
		return
	}
	addrs, _ := net.InterfaceAddrs()
	for _, addr := range addrs {
		ip, _, err := net.ParseCIDR(addr.String())
		if err == nil && ip.To4() != nil && ip.IsPrivate() {
			log.Printf("LAN client URL: http://%s%s", net.JoinHostPort(ip.String(), port), dashboardPath)
		}
	}
}

func serve(ctx context.Context, c config, listener net.Listener) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	m := newMarket(c)
	accountURL := "https://paper-api.alpaca.markets"
	if c.account == "live" {
		accountURL = "https://api.alpaca.markets"
	}
	client := &http.Client{Timeout: 12 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	defer client.CloseIdleConnections()
	equities := alpaca{cfg: c, client: client, dataURL: "https://data.alpaca.markets", accountURL: accountURL}
	dialer := net.Dialer{Timeout: 10 * time.Second}
	indices := databento{key: c.dbKey, symbols: c.indices, dial: dialer.DialContext}
	var workers sync.WaitGroup
	m.history.restore(c)
	workers.Add(6)
	go func() { defer workers.Done(); m.sampleHistory(ctx) }()
	go func() { defer workers.Done(); equities.backfillHistory(ctx, m) }()
	go func() { defer workers.Done(); indices.backfillVIX(ctx, client, m) }()
	go func() { defer workers.Done(); equities.run(ctx, m) }()
	go func() { defer workers.Done(); equities.streamTrades(ctx, m) }()
	go func() { defer workers.Done(); indices.run(ctx, m) }()
	researchClient := &http.Client{Timeout: 40 * time.Second, CheckRedirect: client.CheckRedirect}
	defer researchClient.CloseIdleConnections()
	moves := newMoveService(m, &equities)
	workers.Add(2)
	go func() { defer workers.Done(); moves.captureOpen(ctx) }()
	go func() { defer workers.Done(); moves.backfillOpen(ctx) }()
	api := &api{market: m, ctx: ctx, moves: moves, research: &researchAPI{cfg: c, client: researchClient,
		account: accountURL, stocks: equities.dataURL, indices: "https://hist.databento.com/v0/timeseries.get_range", slots: make(chan struct{}, 4)}}
	server := &http.Server{Handler: api.handler(), ReadHeaderTimeout: 5 * time.Second, WriteTimeout: 10 * time.Second, IdleTimeout: 60 * time.Second}
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	logListener(listener.Addr())
	var serveErr error
	select {
	case <-ctx.Done():
	case serveErr = <-done:
		cancel()
	}
	shutdown, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	if err := server.Shutdown(shutdown); err != nil {
		server.Close()
		if serveErr == nil {
			serveErr = err
		}
	}
	api.streams.Wait()
	workers.Wait()
	if err := m.history.save(c); err != nil {
		log.Printf("history checkpoint: %v", err)
	}
	if errors.Is(serveErr, http.ErrServerClosed) {
		return nil
	}
	return serveErr
}

func run() error {
	cfg, err := readConfig()
	if err != nil {
		return err
	}
	for _, required := range []string{"VIX", "TNX"} {
		if !slices.Contains(cfg.indices, required) {
			cfg.indices = append(cfg.indices, required)
		}
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ln, err := net.Listen("tcp", cfg.addr)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", cfg.addr, err)
	}
	return serve(ctx, cfg, ln)
}

func main() {
	time.Local = marketZone // Terminal timestamps follow the exchange, regardless of the Ubuntu host zone.
	if err := run(); err != nil {
		log.Fatal(err)
	}
}
