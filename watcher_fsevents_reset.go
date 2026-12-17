// Copyright (c) 2014-2015 The Notify Authors. All rights reserved.
// Use of this source code is governed by the MIT license that can be
// found in the LICENSE file.

//go:build darwin && !kqueue && cgo && !ios
// +build darwin,!kqueue,cgo,!ios

package notify

// currentEventID reads the journal head; a variable so tests can move it.
var currentEventID = CurrentEventID

// journalReset reports whether fromID lies above the journal head, which
// only happens when fseventsd started its ID space over (observed
// 2026-12-16 after an fseventsd restart: head 27.9M, cursor 3.54G). A
// stream seeded above the head replays nothing and reports HistoryDone at
// the seed, so without this check the watch silently stops seeing changes.
//
// On a reset it forwards one root EventIdsWrapped event, the flag FSEvents
// itself uses for "journal positions are no longer comparable", which the
// consumer treats as fatal: full scan, replay seed reset, watch restart.
// It returns the position to continue from: the head once the signal was
// delivered, or fromID unchanged when the consumer channel was full, so
// the next poll detects the reset again instead of losing it.
func (w *watch) journalReset(fromID uint64) (next uint64, reset bool) {
	head := currentEventID()
	if fromID <= head {
		return fromID, false
	}
	select {
	case w.c <- &event{fse: FSEvent{Path: w.path, Flags: uint32(FSEventsEventIdsWrapped), ID: head}, event: FSEventsEventIdsWrapped}:
		healprintf("journal reset path=%s cursor=%d head=%d: forwarded root rescan, rebased\n", w.path, fromID, head)
		return head, true
	default:
		healprintf("journal reset path=%s cursor=%d head=%d: consumer busy, retrying next poll\n", w.path, fromID, head)
		return fromID, true
	}
}
