// Copyright (c) 2014-2015 The Notify Authors. All rights reserved.
// Use of this source code is governed by the MIT license that can be
// found in the LICENSE file.

//go:build darwin && !kqueue && cgo && !ios
// +build darwin,!kqueue,cgo,!ios

package notify

import (
	"errors"
	"strings"
	"sync/atomic"
	"time"
)

const (
	failure = uint32(FSEventsMustScanSubDirs | FSEventsUserDropped | FSEventsKernelDropped)
	filter  = uint32(FSEventsCreated | FSEventsRemoved | FSEventsRenamed |
		FSEventsModified | FSEventsInodeMetaMod)
)

// FSEvent represents single file event. It is created out of values passed by
// FSEvents to FSEventStreamCallback function.
type FSEvent struct {
	Path  string // real path of the file or directory
	ID    uint64 // ID of the event (FSEventStreamEventId)
	Flags uint32 // joint FSEvents* flags (FSEventStreamEventFlags)
}

// splitflags separates event flags from single set into slice of flags.
func splitflags(set uint32) (e []uint32) {
	for i := uint32(1); set != 0; i, set = i<<1, set>>1 {
		if (set & 1) != 0 {
			e = append(e, i)
		}
	}
	return
}

// historyLen is the number of paths in each of the two generations of a
// watch's history, so a watch remembers at most 2*historyLen paths.
//
// fseventsd merges the flags of all events for a path into one in-memory
// record, and repeats them in every later event for that path until it writes
// the record out. It writes its records out once it has collected 2730 of them
// (measured on macOS 26), and often sooner. Once historyLen other paths have
// changed since a path last did, fseventsd no longer repeats old flags for it,
// so strip can forget the path.
const historyLen = 8192

// history remembers the last Created or Removed state that strip saw for each
// path. New states go into the current generation. When that is full, it
// becomes the previous generation and the one before it is dropped, so a path
// is remembered until at least historyLen other paths have been recorded after
// its last event.
type history struct {
	cur, old map[string]uint32
}

func (h *history) get(path string) uint32 {
	if state, ok := h.cur[path]; ok {
		return state
	}
	return h.old[path]
}

func (h *history) set(path string, state uint32) {
	s, ok := h.cur[path]
	if ok && s == state {
		return
	}
	if !ok && len(h.cur) >= historyLen {
		h.old, h.cur = h.cur, nil
	}
	if h.cur == nil {
		h.cur = make(map[string]uint32)
	}
	// Copy the path, which usually shares memory with the full event path
	// and would otherwise keep all of it allocated.
	h.cur[string([]byte(path))] = state
}

// watch represents a filesystem watchpoint. It is a higher level abstraction
// over FSEvents' stream, which implements filtering of file events based
// on path and event set. It emulates non-recursive watch-point by filtering out
// events which paths are more than 1 level deeper than the watched path.
type watch struct {
	// prev stores the Created or Removed state of recently changed paths, in
	// order to filter out the old flags FSEvents repeats in later events.
	prev    history
	c       chan<- EventInfo
	stream  *stream
	path    string
	events  uint32
	isrec   int32
	flushed bool
	// dropped counts events Dispatch could not hand to the consumer because
	// the channel was full. The next successful send is preceded by one
	// synthetic MustScanSubDirs event for the watched root, so the consumer
	// rescans instead of silently missing the dropped events (the same
	// contract fseventsd itself uses).
	dropped atomic.Int64
	// lastID is the highest journal ID Dispatch has examined. A heal replay
	// starts here, so it re-delivers exactly the events fseventsd dropped
	// (a UserDropped flag means the client failed to read; the on-disk
	// journal still holds the events).
	lastID atomic.Uint64
	// healTargetID is the journal ID of the flagged event the in-flight
	// heal covers. Flagged events with ID <= healTargetID arrive via the
	// heal's own replay: their drop flags are latched junk (fseventsd merges
	// them into coalesced records), so they are stripped, not re-healed.
	healTargetID atomic.Uint64
	// live is true once the stream finished its initial historical replay
	// (HistoryDone observed since the last stream start).
	live bool
	// replaying is true from a heal's stream restart until that stream's
	// HistoryDone. Drop flags anywhere in the replay - including the startup
	// window before the first replayed record - mark delivery holes whose
	// events the journal holds (measured 2026-10-11: zero flagged IDs
	// reappear across replay rounds), so they defer to the follow-up heal at
	// HistoryDone rather than forwarding; each forward costs the consumer a
	// full scan (measured 2026-10-13: 32 forwarded flags in 45 minutes on a
	// busy tree, all in replay startup windows). A stream started without
	// history never sets replaying, so its drop flags still forward.
	replaying bool
	// delivered is true once this stream incarnation has examined at least
	// one event, which proves the journal reaches the stream's start
	// position. A flagged event during a replay with delivered set marks a
	// hole inside the replayed range - the journal holds those events, so
	// the watch heals from the last examined ID instead of forwarding the
	// flag (which costs the consumer a full rescan). A flagged event with
	// delivered unset is the replay's very first record: its gap may extend
	// below the requested start (journal genuinely shorter than the seed),
	// so it is forwarded for a full scan.
	delivered bool
	// healDisabled is set when a heal's stream restart fails; flagged
	// events then fall back to being forwarded (consumer full-scan).
	healDisabled bool
	// pendingFrom/pendingTarget collect mid-replay drop holes for one
	// deferred follow-up heal at HistoryDone. Restarting per flagged record
	// stormed (measured 1757 restarts in 10 minutes, still not converging):
	// each restart's replay takes new drops almost immediately. Deferring
	// lets the current replay deliver its bulk and bounds restarts to one
	// per completed replay; hasPending marks the pair valid.
	pendingFrom   uint64
	pendingTarget uint64
	pendingCount  int
	hasPending    bool
	// restartStream restarts the watch's stream replaying from the given
	// journal ID. Set by fsevents.watch; a field so tests can stub it.
	restartStream func(sinceID uint64) error
	// scheduleRestart restarts the stream from the given ID after the poll
	// interval (poll mode). Set by fsevents.watch; a field so tests can
	// stub it.
	scheduleRestart func(fromID uint64, d time.Duration)
	// pollGapMin is the smallest range (journal IDs from the hole to the
	// head) of the current chain of polls with unresolved holes, reached at
	// pollGapSince (zero: no chain). See pollStuck.
	pollGapMin   uint64
	pollGapSince time.Time
	// pollGen invalidates superseded poll restart timers.
	pollGen int
}

// Example format:
//
//	~ $ (trigger command) # (event set) -> (effective event set)
//
// Heuristics:
//
// 1. Create event is removed when it was present in previous event set.
// Example:
//
//	~ $ echo > file # Create|Write -> Create|Write
//	~ $ echo > file # Create|Write|InodeMetaMod -> Write|InodeMetaMod
//
// 2. Remove event is removed if it was present in previouse event set.
// Example:
//
//	~ $ touch file # Create -> Create
//	~ $ rm file    # Create|Remove -> Remove
//	~ $ touch file # Create|Remove -> Create
//
// 3. Write event is removed if not followed by InodeMetaMod on existing
// file. Example:
//
//	~ $ echo > file   # Create|Write -> Create|Write
//	~ $ chmod +x file # Create|Write|ChangeOwner -> ChangeOwner
//
// 4. Write&InodeMetaMod is removed when effective event set contain Remove event.
// Example:
//
//	~ $ echo > file # Write|InodeMetaMod -> Write|InodeMetaMod
//	~ $ rm file     # Remove|Write|InodeMetaMod -> Remove
func (w *watch) strip(base string, set uint32) uint32 {
	const (
		write = FSEventsModified | FSEventsInodeMetaMod
		both  = FSEventsCreated | FSEventsRemoved
	)
	prev := w.prev.get(base)
	next := prev
	switch prev {
	case FSEventsCreated:
		set &^= FSEventsCreated
		if set&FSEventsRemoved != 0 {
			next = FSEventsRemoved
			set &^= write
		}
	case FSEventsRemoved:
		set &^= FSEventsRemoved
		if set&FSEventsCreated != 0 {
			next = FSEventsCreated
		}
	default:
		switch set & both {
		case FSEventsCreated:
			next = FSEventsCreated
		case FSEventsRemoved:
			next = FSEventsRemoved
			set &^= write
		}
	}
	// Set the state even when it is unchanged, so that a path which keeps
	// changing stays in the current generation.
	if next != 0 {
		w.prev.set(base, next)
	}
	dbgprintf("split()=%v\n", Event(set))
	return set
}

// coveredID limits the journal ID reported with an event to the start of an
// unresolved hole. The consumer persists the highest ID it has processed as
// the position to resume from after a restart; the events in the hole have not
// been delivered yet, so a higher ID would make a restart skip them for good.
func (w *watch) coveredID(id uint64) uint64 {
	if w.hasPending && w.pendingFrom < id {
		return w.pendingFrom
	}
	return id
}

// flushDropped emits one synthetic MustScanSubDirs event for the watched
// root if earlier Dispatch sends found the consumer channel full. If the
// channel is still full the count is kept and the next Dispatch retries, so
// the signal is never lost.
func (w *watch) flushDropped() {
	n := w.dropped.Load()
	if n == 0 {
		return
	}
	select {
	case w.c <- &event{
		fse:   FSEvent{Path: w.path, Flags: uint32(FSEventsMustScanSubDirs)},
		event: FSEventsMustScanSubDirs,
	}:
		w.dropped.Store(0)
		healprintf("synthetic drop flag path=%s dropped=%d: consumer channel was full\n", w.path, n)
	default:
	}
}

// heal restarts the watch's stream replaying the journal from the last
// examined event ID. fseventsd journals events before delivering them, so a
// UserDropped flag means the client failed to read events that the journal
// still holds: the replay re-delivers exactly the dropped range, in order,
// and the flagged record itself (its drop flags are stripped on the way
// through Dispatch since they refer to the gap being healed). Returns false
// if the restart failed; the caller then forwards the flagged event so the
// consumer heals with a full rescan instead.
func (w *watch) heal(targetID uint64) bool {
	return w.healFrom(w.lastID.Load(), targetID)
}

// maxSurgicalHoles bounds how many mid-replay drop holes justify a surgical
// follow-up replay. Beyond it the replay is lossy enough that each follow-up
// would re-replay millions of records and collect fresh holes; one consumer
// full-scan is cheaper and terminal.
const maxSurgicalHoles = 64

// healFrom restarts the stream replaying from fromID; targetID is the
// highest flagged ID the replay covers (kept for diagnostics). Drop flags
// are delivery-time annotations, so any flagged record the replay delivers
// marks a fresh hole and is collected for the next follow-up.
func (w *watch) healFrom(fromID, targetID uint64) bool {
	if w.restartStream == nil {
		healprintf("heal ABORT path=%s target=%d: no restartStream\n", w.path, targetID)
		return false
	}
	if next, reset := w.journalReset(fromID); reset {
		// Nothing to replay above the head; the consumer full-scans.
		w.lastID.Store(next)
		return false
	}
	w.healTargetID.Store(targetID)
	if err := w.restartStream(fromID); err != nil {
		w.healDisabled = true
		healprintf("heal FAILED path=%s target=%d from=%d: %v\n", w.path, targetID, fromID, err)
		return false
	}
	w.live = false // set back on the restarted stream's HistoryDone
	w.replaying = true
	w.delivered = false
	w.hasPending = false
	w.pendingCount = 0
	healprintf("heal OK path=%s target=%d replay from=%d\n", w.path, targetID, fromID)
	return true
}

// Dispatch is a stream function which forwards given file events for the watched
// path to underlying FileInfo channel.
//
// Sends are non-blocking: Dispatch runs on the serial dispatch queue that
// fseventsd delivers to, and a blocking send stalls that queue, which makes
// fseventsd drop events for the stream and flag later events with
// MustScanSubDirs/UserDropped - each of which costs the consumer a full
// rescan. Dropping here with a synthetic flag (flushDropped) keeps the queue
// flowing and collapses a drop storm into a single rescan signal.
func (w *watch) Dispatch(ev []FSEvent) {
	w.flushDropped()
	events := atomic.LoadUint32(&w.events)
	isrec := (atomic.LoadInt32(&w.isrec) == 1)
	for i := range ev {
		if ev[i].Flags&FSEventsHistoryDone != 0 {
			w.flushed = true
			w.replaying = false
			if d := PollInterval(); d > 0 {
				w.pollHistoryDone(ev[i].ID, d)
				continue
			}
			if w.hasPending && !w.healDisabled {
				from, target, count := w.pendingFrom, w.pendingTarget, w.pendingCount
				w.hasPending = false
				w.pendingCount = 0
				if count >= maxSurgicalHoles {
					// The replay was too lossy for surgical hole-chasing:
					// each follow-up would re-replay millions of records
					// and collect fresh holes. One consumer full-scan
					// re-establishes completeness instead. HistoryDone
					// means the stream has caught up, so it is LIVE again:
					// restoring live is what re-arms immediate per-flag
					// heals. Without it the watch stuck in live=false
					// deferred every later drop flag into a pending set no
					// future HistoryDone would ever judge, silently
					// suppressing drop signals (observed live 2026-10-12:
					// 15,627 flags deferred over 57 minutes).
					healprintf("replay too lossy path=%s holes=%d: forwarding one root rescan\n", w.path, count)
					w.live = true
					select {
					case w.c <- &event{fse: FSEvent{Path: w.path, Flags: uint32(FSEventsMustScanSubDirs)}, event: FSEventsMustScanSubDirs}:
					default:
					}
					continue
				}
				// The replay finished; start the single follow-up replay
				// covering every hole this replay flagged. On failure the
				// stripped flags must not vanish: forward a synthetic root
				// rescan (the flushDropped contract) so the consumer
				// full-scans.
				healprintf("follow-up heal path=%s from=%d target=%d holes=%d\n", w.path, from, target, count)
				if !w.healFrom(from, target) {
					select {
					case w.c <- &event{fse: FSEvent{Path: w.path, Flags: uint32(FSEventsMustScanSubDirs)}, event: FSEventsMustScanSubDirs}:
					default:
					}
				}
				continue
			}
			w.live = true
			healprintf("HistoryDone path=%s ID=%d live=true\n", w.path, ev[i].ID)
			continue
		}
		if !w.flushed && !replayHistorical.Load() {
			continue
		}
		dbgprintf("%v (0x%x) (%s, i=%d, ID=%d, len=%d)\n", Event(ev[i].Flags),
			ev[i].Flags, ev[i].Path, i, ev[i].ID, len(ev))
		if flags := ev[i].Flags; flags&failure != 0 {
			if flags&uint32(FSEventsUserDropped) != 0 {
				target := w.healTargetID.Load()
				switch {
				case !w.healDisabled && replayHistorical.Load() && w.live:
					// fseventsd dropped deliveries for this stream. The
					// journal holds the events; heal by replaying the gap
					// instead of making the consumer full-scan. The rest of
					// this batch (IDs beyond the gap) re-arrives via replay.
					// Requires replayHistorical: a heal's replayed events
					// are historical, so without it they would be dropped
					// at the gate above and the gap would be lost.
					if w.heal(ev[i].ID) {
						return
					}
					// Heal failed: forward the flags (consumer full-scans).
				case !w.healDisabled && replayHistorical.Load() && (w.replaying || (!w.live && w.delivered)):
					// Drop during a heal's replay. Drop flags are delivery-time
					// annotations, not journaled (measured 2026-10-11:
					// flagged records sit at fresh delivery holes, and zero
					// flagged IDs reappear across replay rounds), so EVERY
					// replay-time flag marks a hole in THIS delivery, including
					// the startup window before the first replayed record (the
					// old stream's lastID still bounds the hole from below).
					// Strip and collect for ONE deferred follow-up heal at
					// HistoryDone - restarting per flag stormed (measured 1757
					// restarts in 10 min without converging), and forwarding
					// each flag fed the consumer's full-scan loop (measured
					// 2026-10-13: 32 forwards in 45 min). The flagged record
					// flows on with any real content.
					//
					// The boot stream (started from the seeded position, not
					// by a heal) replays too but never sets replaying: once
					// it has examined a record (delivered) the journal
					// provably covers its start, so its flags are the same
					// delivery holes and defer the same way. Measured
					// 2026-11-24: 188 boot-replay flags forwarded within 5 s
					// of a restart, each a consumer full-folder scan, all
					// after tens of thousands of delivered records. Only a
					// flag on the very first record still forwards (the
					// journal may not reach the seed).
					if !w.hasPending {
						w.pendingFrom = w.lastID.Load()
						w.pendingTarget = ev[i].ID
						w.hasPending = true
					} else if ev[i].ID > w.pendingTarget {
						w.pendingTarget = ev[i].ID
					}
					w.pendingCount++
					healprintf("mid-replay flag DEFERRED path=%s ID=%d hole from=%d\n", w.path, ev[i].ID, w.pendingFrom)
					ev[i].Flags &^= uint32(FSEventsUserDropped | FSEventsMustScanSubDirs)
				default:
					healprintf("flag FORWARDED path=%s ID=%d flags=0x%x target=%d live=%v healDisabled=%v replayHistorical=%v\n",
						w.path, ev[i].ID, ev[i].Flags, target, w.live, w.healDisabled, replayHistorical.Load())
				}
			} else {
				// Without UserDropped the loss is fseventsd's own (kernel
				// queue overflow): the journal lacks the events, no replay
				// can recover them, and the flag goes to the consumer.
				healprintf("flag FORWARDED path=%s ID=%d flags=0x%x: not UserDropped, not healable by replay\n",
					w.path, ev[i].ID, ev[i].Flags)
			}
			if ev[i].Flags&failure != 0 && failure&events == 0 {
				// TODO(rjeczalik): missing error handling
				continue
			}
		}
		// The event has been examined (forwarded, filtered or deliberately
		// suppressed); a heal replay starts after it, so only events Dispatch
		// never saw are re-delivered. Examining anything at all also proves
		// the journal reaches this stream's start position.
		w.lastID.Store(ev[i].ID)
		w.delivered = true
		if !strings.HasPrefix(ev[i].Path, w.path) {
			continue
		}
		n := len(w.path)
		base := ""
		if len(ev[i].Path) > n {
			if ev[i].Path[n] != '/' {
				continue
			}
			base = ev[i].Path[n+1:]
			if !isrec && strings.IndexByte(base, '/') != -1 {
				continue
			}
		}
		// TODO(rjeczalik): get diff only from filtered events?
		e := w.strip(base, ev[i].Flags) & events
		if e == 0 {
			continue
		}
		fse := ev[i]
		fse.ID = w.coveredID(fse.ID)
		for _, e := range splitflags(e) {
			dbgprintf("%d: single event: %v", ev[i].ID, Event(e))
			select {
			case w.c <- &event{
				fse:   fse,
				event: Event(e),
			}:
			default:
				w.dropped.Add(1)
			}
		}
	}
	w.flushDropped()
}

// Stop closes underlying FSEvents stream and stops dispatching events.
func (w *watch) Stop() {
	w.stream.Stop()
	// TODO(rjeczalik): make (*stream).Stop flush synchronously undelivered events,
	// so the following hack can be removed. It should flush all the streams
	// concurrently as we care not to block too much here.
	atomic.StoreUint32(&w.events, 0)
	atomic.StoreInt32(&w.isrec, 0)
}

// fsevents implements Watcher and RecursiveWatcher interfaces backed by FSEvents
// framework.
type fsevents struct {
	watches map[string]*watch
	c       chan<- EventInfo
}

func newWatcher(c chan<- EventInfo) watcher {
	return &fsevents{
		watches: make(map[string]*watch),
		c:       c,
	}
}

func (fse *fsevents) watch(path string, event Event, isrec int32) (err error) {
	if _, ok := fse.watches[path]; ok {
		return errAlreadyWatched
	}
	w := &watch{
		c:      fse.c,
		path:   path,
		events: uint32(event),
		isrec:  isrec,
	}
	w.restartStream = func(sinceID uint64) error {
		w.stream.Stop()
		w.stream = newStreamSince(w.path, w.Dispatch, sinceID)
		return w.stream.Start()
	}
	w.scheduleRestart = w.schedulePollRestart
	w.stream = newStream(path, w.Dispatch)
	if err = w.stream.Start(); err != nil {
		return err
	}
	fse.watches[path] = w
	return nil
}

func (fse *fsevents) unwatch(path string) (err error) {
	w, ok := fse.watches[path]
	if !ok {
		return errNotWatched
	}
	w.stream.Stop()
	delete(fse.watches, path)
	return nil
}

// Watch implements Watcher interface. It fails with non-nil error when setting
// the watch-point by FSEvents fails or with errAlreadyWatched error when
// the given path is already watched.
func (fse *fsevents) Watch(path string, event Event) error {
	return fse.watch(path, event, 0)
}

// Unwatch implements Watcher interface. It fails with errNotWatched when
// the given path is not being watched.
func (fse *fsevents) Unwatch(path string) error {
	return fse.unwatch(path)
}

// Rewatch implements Watcher interface. It fails with errNotWatched when
// the given path is not being watched or with errInvalidEventSet when oldevent
// does not match event set the watch-point currently holds.
func (fse *fsevents) Rewatch(path string, oldevent, newevent Event) error {
	w, ok := fse.watches[path]
	if !ok {
		return errNotWatched
	}
	if !atomic.CompareAndSwapUint32(&w.events, uint32(oldevent), uint32(newevent)) {
		return errInvalidEventSet
	}
	atomic.StoreInt32(&w.isrec, 0)
	return nil
}

// RecursiveWatch implements RecursiveWatcher interface. It fails with non-nil
// error when setting the watch-point by FSEvents fails or with errAlreadyWatched
// error when the given path is already watched.
func (fse *fsevents) RecursiveWatch(path string, event Event) error {
	return fse.watch(path, event, 1)
}

// RecursiveUnwatch implements RecursiveWatcher interface. It fails with
// errNotWatched when the given path is not being watched.
//
// TODO(rjeczalik): fail if w.isrec == 0?
func (fse *fsevents) RecursiveUnwatch(path string) error {
	return fse.unwatch(path)
}

// RecursiveRewatch implements RecursiveWatcher interface. It fails:
//
//   - with errNotWatched when the given path is not being watched
//   - with errInvalidEventSet when oldevent does not match the current event set
//   - with errAlreadyWatched when watch-point given by the oldpath was meant to
//     be relocated to newpath, but the newpath is already watched
//   - a non-nil error when setting the watch-point with FSEvents fails
//
// TODO(rjeczalik): Improve handling of watch-point relocation? See two TODOs
// that follows.
func (fse *fsevents) RecursiveRewatch(oldpath, newpath string, oldevent, newevent Event) error {
	switch [2]bool{oldpath == newpath, oldevent == newevent} {
	case [2]bool{true, true}:
		w, ok := fse.watches[oldpath]
		if !ok {
			return errNotWatched
		}
		atomic.StoreInt32(&w.isrec, 1)
		return nil
	case [2]bool{true, false}:
		w, ok := fse.watches[oldpath]
		if !ok {
			return errNotWatched
		}
		if !atomic.CompareAndSwapUint32(&w.events, uint32(oldevent), uint32(newevent)) {
			return errors.New("invalid event state diff")
		}
		atomic.StoreInt32(&w.isrec, 1)
		return nil
	default:
		// TODO(rjeczalik): rewatch newpath only if exists?
		// TODO(rjeczalik): migrate w.prev to new watch?
		if _, ok := fse.watches[newpath]; ok {
			return errAlreadyWatched
		}
		if err := fse.Unwatch(oldpath); err != nil {
			return err
		}
		// TODO(rjeczalik): revert unwatch if watch fails?
		return fse.watch(newpath, newevent, 1)
	}
}

// Close unwatches all watch-points.
func (fse *fsevents) Close() error {
	for _, w := range fse.watches {
		w.Stop()
	}
	fse.watches = nil
	return nil
}
