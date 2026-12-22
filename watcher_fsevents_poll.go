// Copyright (c) 2014-2015 The Notify Authors. All rights reserved.
// Use of this source code is governed by the MIT license that can be
// found in the LICENSE file.

//go:build darwin && !kqueue && cgo && !ios
// +build darwin,!kqueue,cgo,!ios

package notify

import (
	"sync/atomic"
	"time"
)

// PollTickName is the name of the synthetic event emitted when a poll-mode
// replay completes. It passes the consumer's watch filter via the barrier
// canary exception (prefix .syncthing.barrier-, suffix .tmp) so its event ID
// reaches the watermark batcher even when the gap contained no file events;
// the scanner ignores it as a temporary file, so it is never indexed.
const PollTickName = ".syncthing.barrier-poll.tmp"

// pollOnlyNanos is the poll-mode interval; 0 disables poll mode (default:
// the classic live stream).
var pollOnlyNanos atomic.Int64

// SetPollOnly switches FSEvents watching to poll mode: instead of keeping a
// live stream running (whose per-event kernel journaling load grows with
// churn until fseventsd overflows and the consumer heals in a vicious
// cycle), each watch replays the journal from its watermark, stops the
// stream at kFSEventStreamEventIdHistoryDone, and re-arms a one-shot replay
// after d. Falling behind is graceful: the journal is a queue, so the gap
// simply grows; there are no drops, no heals, no stream restarts. Boot and
// poll paths are identical, so every recovery is one replay.
func SetPollOnly(d time.Duration) {
	pollOnlyNanos.Store(int64(d))
}

// PollInterval reports the poll-mode interval, 0 when disabled.
func PollInterval() time.Duration {
	return time.Duration(pollOnlyNanos.Load())
}

// pollStuckAfter bounds how long a poll chain may keep replaying from an
// unresolved hole without getting closer to the head of the journal. The
// range is replayed whole every round, and on a busy machine each round
// collects a new hole near its start while the head moves on. Measured
// 2026-12-22: from 18:25:50 to 18:40:59 the replayed range grew from 9.8M to
// 16.2M IDs, with fseventsd at 73-75% CPU. Past this bound one consumer
// full-scan replaces the chase, like maxSurgicalHoles for live streams; a
// chain that still shrinks is left to finish.
const pollStuckAfter = 5 * time.Minute

// pollStuck records the size of a deferred poll's range and reports whether
// the chain has gone pollStuckAfter without a new smallest range.
func (w *watch) pollStuck(gap uint64, now time.Time) bool {
	if w.pollGapSince.IsZero() || gap < w.pollGapMin {
		w.pollGapMin, w.pollGapSince = gap, now
		return false
	}
	return now.Sub(w.pollGapSince) >= pollStuckAfter
}

// pollHistoryDone replaces the live-stream HistoryDone handling in poll
// mode: persist the high-water mark, tick the consumer, stop the stream,
// and schedule the next poll. If a drop flag was deferred during this
// poll's replay, the next poll starts from the hole start rather than the
// end (same semantics as the live-mode follow-up replay).
func (w *watch) pollHistoryDone(id uint64, d time.Duration) {
	w.lastID.Store(id)
	from := id
	if w.hasPending {
		from = w.pendingFrom
		healprintf("poll hole deferred path=%s from=%d target=%d count=%d\n",
			w.path, w.pendingFrom, w.pendingTarget, w.pendingCount)
		w.hasPending = false
		w.pendingCount = 0
		var gap uint64
		if id > from {
			gap = id - from
		}
		if w.pollStuck(gap, time.Now()) {
			healprintf("poll holes not converging path=%s from=%d head=%d: forwarding one root rescan\n", w.path, from, id)
			from = id
			w.pollGapSince = time.Time{}
			// Through the dropped counter: it is retried until delivered.
			w.dropped.Add(1)
			w.flushDropped()
		}
	} else {
		w.pollGapSince = time.Time{}
	}
	// The next poll starts at from: everything below it has been delivered
	// (see coveredID).
	covered := id
	if from < id {
		covered = from
	}
	select {
	case w.c <- &event{fse: FSEvent{Path: w.path + "/" + PollTickName, ID: covered, Flags: uint32(FSEventsCreated | FSEventsIsFile)}, event: Create}:
	default:
	}
	if w.stream != nil {
		w.stream.Stop()
	}
	w.live = false
	if next, reset := w.journalReset(from); reset {
		w.lastID.Store(next)
		from = next
	}
	healprintf("poll done path=%s ID=%d next from=%d in=%v\n", w.path, id, from, d)
	if w.scheduleRestart != nil {
		w.scheduleRestart(from, d)
	}
}
