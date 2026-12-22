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

// pollRound replays one poll that finds a hole right after `from` and ends
// at `head`, and returns where the next poll starts.
func pollRound(w *watch, next *uint64, from, head uint64) uint64 {
	w.replaying = true
	w.lastID.Store(from)
	w.Dispatch([]FSEvent{{Path: "/watched/a", Flags: uint32(FSEventsMustScanSubDirs | FSEventsUserDropped), ID: from + 1}})
	w.Dispatch([]FSEvent{{Flags: uint32(FSEventsHistoryDone), ID: head}})
	return *next
}

func pollStuckWatch(t *testing.T) (*watch, chan EventInfo, *uint64) {
	SetPollOnly(5 * time.Second)
	replayHistorical.Store(true)
	t.Cleanup(func() {
		SetPollOnly(0)
		replayHistorical.Store(false)
	})
	c := make(chan EventInfo, 256)
	next := new(uint64)
	w := &watch{c: c, path: "/watched", isrec: 1, flushed: true,
		events: uint32(Create | FSEventsMustScanSubDirs | FSEventsUserDropped | FSEventsKernelDropped)}
	w.scheduleRestart = func(from uint64, _ time.Duration) { *next = from }
	return w, c, next
}

// agePollChain makes the current chain look pollStuckAfter old.
func agePollChain(w *watch) {
	if !w.pollGapSince.IsZero() {
		w.pollGapSince = w.pollGapSince.Add(-pollStuckAfter)
	}
}

func rootRescans(c chan EventInfo) int {
	n := 0
	for {
		select {
		case ei := <-c:
			if ei.Event()&FSEventsMustScanSubDirs != 0 && ei.Path() == "/watched" {
				n++
			}
		default:
			return n
		}
	}
}

// The runaway of 2026-12-22 18:25: every round finds a hole near its start
// while the head moves on. One root rescan must end it, from the head.
func TestPollHolesNotConvergingFallBackToRescan(t *testing.T) {
	w, c, next := pollStuckWatch(t)
	from, head := uint64(1000), uint64(100000)
	for i := 0; i < 3; i++ {
		from = pollRound(w, next, from, head)
		if from >= head {
			t.Fatalf("gave up before pollStuckAfter: next from=%d head=%d", from, head)
		}
		head += 50000
	}
	if n := rootRescans(c); n != 0 {
		t.Fatalf("%d root rescans before pollStuckAfter", n)
	}
	agePollChain(w)
	if from = pollRound(w, next, from, head); from != head {
		t.Fatalf("next from=%d, want the head %d", from, head)
	}
	if n := rootRescans(c); n != 1 {
		t.Fatalf("%d root rescans, want 1", n)
	}
	// The next hole starts a new chain with its own allowance.
	if next := pollRound(w, next, from, head+10); next == head+10 {
		t.Fatal("a fresh hole fell back at once")
	}
}

// A chain that keeps getting closer to the head must not cost a full scan.
func TestPollHolesConvergingKeepReplaying(t *testing.T) {
	w, c, next := pollStuckWatch(t)
	from, head := uint64(1000), uint64(100000)
	for i := 0; i < 4; i++ {
		agePollChain(w)
		if got := pollRound(w, next, from, head); got >= head {
			t.Fatalf("fell back although the range shrank: from=%d head=%d", got, head)
		}
		from += 20000
	}
	if n := rootRescans(c); n != 0 {
		t.Fatalf("%d root rescans for a shrinking range", n)
	}
}

// A full consumer channel must delay the rescan, not lose it.
func TestPollStuckRescanSurvivesFullChannel(t *testing.T) {
	w, _, next := pollStuckWatch(t)
	c := make(chan EventInfo, 1)
	w.c = c
	c <- &event{fse: FSEvent{Path: "/watched/x"}, event: Create}
	pollRound(w, next, 1000, 100000)
	agePollChain(w)
	pollRound(w, next, 1000, 150000)
	<-c
	w.Dispatch(nil)
	if n := rootRescans(c); n != 1 {
		t.Fatalf("%d root rescans after the channel drained, want 1", n)
	}
}

// highestID drains c and returns the highest journal ID a consumer would
// persist.
func highestID(c chan EventInfo) uint64 {
	var max uint64
	for {
		select {
		case ei := <-c:
			if id := ei.Sys().(interface{ EventID() uint64 }).EventID(); id > max {
				max = id
			}
		default:
			return max
		}
	}
}

// Events after an undelivered hole, and the poll's closing tick, must not
// report IDs above the hole: the consumer persists the highest one, and a
// restart would then skip the hole. Seen 2026-12-22: unresolved from
// 827,236,508, resumed after a restart from 842,224,583.
func TestReportedIDsStayBelowUnresolvedHole(t *testing.T) {
	w, c, _ := pollStuckWatch(t)
	created := uint32(FSEventsCreated | FSEventsIsFile)
	w.replaying = true
	w.Dispatch([]FSEvent{
		{Path: "/watched/a", Flags: created, ID: 100},
		{Path: "/watched/b", Flags: created | uint32(FSEventsMustScanSubDirs|FSEventsUserDropped), ID: 200},
		{Path: "/watched/c", Flags: created, ID: 300},
		{Flags: uint32(FSEventsHistoryDone), ID: 400},
	})
	if got := highestID(c); got != 100 {
		t.Fatalf("highest reported ID = %d with a hole after 100", got)
	}
	// The follow-up poll delivers the hole; the position moves on.
	w.replaying = true
	w.Dispatch([]FSEvent{
		{Path: "/watched/d", Flags: created, ID: 150},
		{Flags: uint32(FSEventsHistoryDone), ID: 500},
	})
	if got := highestID(c); got != 500 {
		t.Fatalf("highest reported ID = %d after the hole was delivered, want 500", got)
	}
}
