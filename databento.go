package main

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"slices"
	"strings"
	"time"
)

const indexDataset = "DBIX.CORE"
const indexGateway = "dbix-core.lsg.databento.com:13000"

type databento struct {
	key     string
	symbols []string
	dial    func(ctx context.Context, network, address string) (net.Conn, error)
}

type indexRecord struct {
	Header struct {
		Type      *int        `json:"rtype"`
		ID        uint32      `json:"instrument_id"`
		Timestamp json.Number `json:"ts_event"`
	} `json:"hd"`
	Symbol  string      `json:"stype_in_symbol"`
	Price   json.Number `json:"price"`
	Code    int         `json:"code"`
	Message string      `json:"msg"`
}

func readLine(scanner *bufio.Scanner) (string, error) {
	if scanner.Scan() {
		return scanner.Text(), nil
	}
	if err := scanner.Err(); err != nil {
		return "", err
	}
	return "", io.EOF
}

func field(line, name string) string {
	for _, part := range strings.Split(line, "|") {
		k, v, _ := strings.Cut(part, "=")
		if k == name {
			return v
		}
	}
	return ""
}

func (d *databento) authenticate(conn net.Conn, scanner *bufio.Scanner) error {
	greeting, err := readLine(scanner)
	if err != nil {
		return err
	}
	if field(greeting, "lsg_version") == "" {
		return errors.New("missing Databento gateway greeting")
	}
	line, err := readLine(scanner)
	if err != nil {
		return err
	}
	challenge := field(line, "cram")
	if challenge == "" {
		return errors.New("missing Databento challenge")
	}
	digest := sha256.Sum256([]byte(challenge + "|" + d.key))
	_, err = fmt.Fprintf(conn, "auth=%x-%s|dataset=%s|encoding=json|pretty_px=0|pretty_ts=0|heartbeat_interval_s=15\n", digest, d.key[len(d.key)-5:], indexDataset)
	if err != nil {
		return err
	}
	reply, err := readLine(scanner)
	if err != nil {
		return err
	}
	if field(reply, "success") != "1" {
		return errors.New("Databento authentication rejected; check key and DBIX.CORE live entitlement")
	}
	return nil
}

func (d *databento) session(ctx context.Context, m *market) error {
	conn, err := d.dial(ctx, "tcp", indexGateway)
	if err != nil {
		return fmt.Errorf("Databento connection failed: %w", err)
	}
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	defer stop()
	if err = conn.SetDeadline(time.Now().Add(15 * time.Second)); err != nil {
		return err
	}
	scanner := bufio.NewScanner(conn)
	if err = d.authenticate(conn, scanner); err != nil {
		return err
	}
	// Replay available observations so a restart between ticks can populate the screen.
	_, err = fmt.Fprintf(conn, "schema=trades|stype_in=raw_symbol|symbols=%s|start=0\nstart_session=1\n", strings.Join(d.symbols, ","))
	if err != nil {
		return err
	}
	replaying := true
	var warning string
	m.status("databento", "replaying", "catching up to the live index feed")
	mapping := make(map[uint32]string)
	for {
		if err = conn.SetReadDeadline(time.Now().Add(25 * time.Second)); err != nil {
			return err
		}
		if !scanner.Scan() {
			if err := scanner.Err(); err != nil {
				return err
			}
			return io.EOF
		}
		var record indexRecord
		if err = json.Unmarshal(scanner.Bytes(), &record); err != nil || record.Header.Type == nil {
			return errors.New("invalid Databento JSON record")
		}
		switch *record.Header.Type {
		case 0x16: // Databento SymbolMappingMsg
			delete(mapping, record.Header.ID)
			if slices.Contains(d.symbols, record.Symbol) {
				mapping[record.Header.ID] = record.Symbol
			}
		case 0x15: // Databento ErrorMsg
			switch record.Code {
			case 4:
				warning = "one or more index symbols could not be resolved"
			case 7:
				warning = "gateway skipped records after slow reading"
			default:
				return fmt.Errorf("Databento gateway error %d; check subscription and entitlement", record.Code)
			}
			if !replaying {
				m.status("databento", "partial", warning)
			}
		case 0x17: // SystemMsg, including the end of intraday replay.
			if replaying && (record.Code == 3 || strings.HasPrefix(strings.ToLower(record.Message), "replay completed")) {
				replaying = false
				if warning != "" {
					m.status("databento", "partial", warning)
				} else {
					m.status("databento", "ok", "")
				}
			}
		case 0: // DBIX.CORE represents an index publication as a Trades record.
			symbol, ok := mapping[record.Header.ID]
			if !ok {
				continue
			}
			price, priceErr := record.Price.Int64()
			ts, tsErr := record.Header.Timestamp.Int64()
			if priceErr != nil || tsErr != nil || ts <= 0 || price <= 0 || price == math.MaxInt64 {
				continue
			}
			m.setIndex(symbol, float64(price)/1e9, time.Unix(0, ts).UTC())
		}
	}
}

func (d *databento) run(ctx context.Context, m *market) {
	if d.key == "" {
		m.status("databento", "unconfigured", "set DATABENTO_API_KEY in .env")
		return
	}
	if len(d.key) != 32 || strings.ContainsAny(d.key, "|\r\n") {
		m.status("databento", "error", "invalid DATABENTO_API_KEY")
		return
	}
	delay := time.Second
	for ctx.Err() == nil {
		start := time.Now()
		err := d.session(ctx, m)
		if ctx.Err() != nil {
			return
		}
		m.status("databento", "error", err.Error())
		if time.Since(start) > time.Minute {
			delay = time.Second
		}
		if !pause(ctx, delay) {
			return
		}
		delay = min(2*delay, time.Minute)
	}
}
