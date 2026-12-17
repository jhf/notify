// Copyright (c) 2014-2015 The Notify Authors. All rights reserved.
// Use of this source code is governed by the MIT license that can be
// found in the LICENSE file.

//go:build darwin && !kqueue && cgo && !ios
// +build darwin,!kqueue,cgo,!ios

package notify

import (
	"testing"
	"time"
)

// Observed 2026-12-16 15:21:34 UTC: fseventsd restarted and its event IDs
// started over (head 27.9M) while the poll cursor sat at 3,545,608,092.
// A replay seeded above the head returns HistoryDone at the seed with no
// events, so the watch replayed the empty future every 5 s for 20 hours
// and missed every local change. The cursor must be compared to the head.
func resetWatch(t *testing.T, c chan EventInfo, head uint64) (*watch, *[]uint64) {
	t.Helper()
	SetPollOnly(5 * time.Second)
	t.Cleanup(func() { SetPollOnly(0) })
	old := currentEventID
	currentEventID = func() uint64 { return head }
	t.Cleanup(func() { currentEventID = old })
	var from []uint64
	w := &watch{c: c, path: "/watched", events: uint32(Create), isrec: 1, flushed: true, replaying: true}
	w.restartStream = func(uint64) error { t.Fatal("poll mode must not restart live"); return nil }
	w.scheduleRestart = func(id uint64, _ time.Duration) { from = append(from, id) }
	return w, &from
}

func TestPollJournalResetSignalsAndRebases(t *testing.T) {
	c := make(chan EventInfo, 8)
	w, from := resetWatch(t, c, 27933452)
	w.Dispatch([]FSEvent{{Flags: uint32(FSEventsHistoryDone), ID: 3545608092}})

	if len(*from) != 1 || (*from)[0] != 27933452 {
		t.Fatalf("next poll from %v, want rebased to the journal head 27933452", *from)
	}
	if got := w.lastID.Load(); got != 27933452 {
		t.Fatalf("lastID = %d, want journal head", got)
	}
	close(c)
	var reset int
	for ei := range c {
		if ei.Event() == FSEventsEventIdsWrapped && ei.Path() == "/watched" {
			reset++
		}
	}
	if reset != 1 {
		t.Fatalf("want exactly one root EventIdsWrapped signal, got %d", reset)
	}
}

func TestPollJournalResetRetriesWhenSignalNotDelivered(t *testing.T) {
	// A full consumer channel must not swallow the reset: keep the old
	// cursor so the next poll detects it again.
	c := make(chan EventInfo)
	w, from := resetWatch(t, c, 100)
	w.Dispatch([]FSEvent{{Flags: uint32(FSEventsHistoryDone), ID: 500}})
	if len(*from) != 1 || (*from)[0] != 500 {
		t.Fatalf("undelivered reset must keep cursor 500 for retry, got %v", *from)
	}
}

func TestPollAtOrBelowHeadIsNotAReset(t *testing.T) {
	c := make(chan EventInfo, 8)
	w, from := resetWatch(t, c, 500)
	w.Dispatch([]FSEvent{{Flags: uint32(FSEventsHistoryDone), ID: 500}})
	if len(*from) != 1 || (*from)[0] != 500 {
		t.Fatalf("from %v, want 500", *from)
	}
	close(c)
	for ei := range c {
		if ei.Event() == FSEventsEventIdsWrapped {
			t.Fatal("cursor equal to head is not a reset")
		}
	}
}

func TestHealAboveHeadSignalsInsteadOfReplaying(t *testing.T) {
	// Live mode: a heal seeded above the head would replay nothing.
	c := make(chan EventInfo, 8)
	old := currentEventID
	currentEventID = func() uint64 { return 10 }
	defer func() { currentEventID = old }()
	w := &watch{c: c, path: "/watched", events: uint32(Create), isrec: 1}
	w.restartStream = func(uint64) error { t.Fatal("must not replay from above the head"); return nil }
	if w.healFrom(900, 950) {
		t.Fatal("heal above the journal head must report failure")
	}
	if ei := <-c; ei.Event() != FSEventsEventIdsWrapped {
		t.Fatalf("got %v, want EventIdsWrapped", ei.Event())
	}
}
