package main

import (
	"context"
	"encoding/json"
	"net/http"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

const dashboardPath = "/api/v1/market"

type api struct {
	market   *market
	research *researchAPI
	moves    *moveService
	ctx      context.Context
	streams  sync.WaitGroup
}

func (a *api) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET "+dashboardPath, func(w http.ResponseWriter, r *http.Request) {
		if websocket.IsWebSocketUpgrade(r) {
			a.stream(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		if r.URL.Query().Get("view") == "expected-move" {
			if a.moves == nil {
				http.Error(w, "expected move unavailable", 503)
				return
			}
			a.moves.serve(w, r)
			return
		}
		if scope := r.URL.Query().Get("history"); scope != "" {
			if scope == "bars" || scope == "calendar" {
				a.research.serve(w, r)
				return
			}
			if scope != "2d" && scope != "breadth" {
				http.Error(w, "history must be 2d, breadth, bars or calendar", http.StatusBadRequest)
				return
			}
			raw, err := a.market.history.encode(scope == "breadth")
			if err != nil {
				http.Error(w, "history unavailable", http.StatusInternalServerError)
				return
			}
			_, _ = w.Write(raw)
			return
		}
		_ = json.NewEncoder(w).Encode(a.market.snapshot(time.Now()))
	})
	return mux
}

func (a *api) stream(w http.ResponseWriter, r *http.Request) {
	a.streams.Add(1)
	defer a.streams.Done()
	upgrader := websocket.Upgrader{HandshakeTimeout: 5 * time.Second}
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer conn.Close()
	// Read control frames and detect a TV that disconnects between updates.
	done := make(chan struct{})
	conn.SetReadLimit(1024)
	go func() {
		defer close(done)
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}()
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		conn.SetWriteDeadline(time.Now().Add(4 * time.Second))
		if err := conn.WriteJSON(a.market.snapshot(time.Now())); err != nil {
			return
		}
		select {
		case <-done:
			return
		case <-a.ctx.Done():
			conn.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseGoingAway, "server stopping"), time.Now().Add(time.Second))
			return
		case <-tick.C:
		}
	}
}
