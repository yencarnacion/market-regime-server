package main

import "math"

// Replay completed SPY setups with only information available at their entry.
// Use non-overlapping 15-minute outcomes within each setup family.
type outcomes struct {
	Hits      int `json:"hits"`
	Trials    int `json:"trials"`
	Ambiguous int `json:"ambiguous"`
}
type setupHistory struct {
	Breakouts  outcomes `json:"breakouts"`
	Reversions outcomes `json:"reversions"`
}

func validRange(b bar) bool {
	return b.Volume > 0 && b.Low > 0 && b.High >= b.Low && b.Close > 0 && b.VWAP > 0
}
func resolveSetup(after []bar, up bool, target, stop float64, r *outcomes) {
	for _, b := range after {
		if !validRange(b) {
			return
		}
		hit, stopped := b.High >= target, b.Low <= stop
		if !up {
			hit, stopped = b.Low <= target, b.High >= stop
		}
		if hit && stopped {
			r.Ambiguous++
			return
		}
		if hit || stopped {
			r.Trials++
			if hit {
				r.Hits++
			}
			return
		}
	}
	r.Trials++ // The target was not reached within the specified horizon.
}
func replaySetups(bars []bar) setupHistory {
	var out setupHistory
	var phaseLow, pv, volume float64
	nextBreak, nextFade := 15, 15
	for i, b := range bars {
		if !validRange(b) {
			continue
		}
		oldLow := phaseLow
		if phaseLow == 0 || b.Low < phaseLow {
			phaseLow = b.Low
		}
		pv += b.VWAP * float64(b.Volume)
		volume += float64(b.Volume)
		if i < 15 || i+15 >= len(bars) || (i < nextBreak && i < nextFade) {
			continue
		}
		var hi, atr float64
		lo := math.Inf(1)
		complete := true
		for _, p := range bars[i-15 : i] {
			if !validRange(p) {
				complete = false
				break
			}
			hi = max(hi, p.High)
			lo = min(lo, p.Low)
			atr += p.High - p.Low
		}
		atr /= 15
		if !complete || atr <= 0 {
			continue
		}
		ahead := bars[i+1 : i+16]
		if i >= nextBreak && (b.Close > hi || b.Close < lo) {
			up := b.Close > hi
			dir := 1.
			if !up {
				dir = -1
			}
			resolveSetup(ahead, up, b.Close+dir*atr, b.Close-dir*atr, &out.Breakouts)
			nextBreak = i + 16
		}
		target := pv / volume
		if i >= nextFade && oldLow > 0 && b.Low <= oldLow && b.Close-b.Low <= atr && target-b.Close >= atr {
			resolveSetup(ahead, true, target, b.Low-atr, &out.Reversions)
			nextFade = i + 16
		}
	}
	return out
}
