# Maintained patches on top of upstream notify

This fork of [syncthing/notify](https://github.com/syncthing/notify) carries
the FSEvents journal-replay series used by the
[jhf/syncthing](https://github.com/jhf/syncthing) soft fork (see its
PATCHES.md and [syncthing#10921](https://github.com/syncthing/syncthing/issues/10921)).

All patches live on the `fsevents-replay` branch (the development branch);
`main` is that branch plus this documentation. The series is one cohesive
feature and is kept as a single branch; the pieces in order:

| Commit | Piece |
|--------|-------|
| `fbdebde` | Bound the FSEvents watcher's path history (merged from upstream work) |
| `272bca3` | Journal replay primitives: `SetSinceEventID` / `ResetSinceEventID` / `CurrentEventID`; a consumer can persist a high-water mark and replay the journal from it instead of rescanning |
| `79d5886` | Never block the delivery queue; drop with a synthetic rescan flag |
| `37a442f` | Heal UserDropped by journal replay instead of making the consumer full-scan |
| `0f37af6` | NOTIFY_DEBUG_HEAL logging for heal decisions (env-gated instrumentation; drop before upstreaming) |
| `c473a2f` | Defer mid-replay drop heals to one follow-up at HistoryDone |
| `be89a9e` | Treat every mid-replay flag as a fresh hole; lossy threshold |
| `df43a3b` | Restore live state on the lossy-replay verdict |
| `1f2f7bb` | ReplayEnabled reports whether drop flags will be healed |
| `3b2657e` | Defer drop flags during the whole replay, not just after first record |
| `9a7d1df` | 1 s stream latency instead of 0 (batches events; far fewer wakeups) |
| `6de31c6` | IgnoreSelf: filter our own process's events server-side via FSEvents device-independent filtering |
| `2721ae2` | Poll-only mode (`SetPollOnly`): replay the journal periodically instead of holding a live stream; the watcher becomes an occasional batch reader |
| `ace5ec5` | IgnoreSelf becomes opt-in (`SetIgnoreSelf`); tests reset latency to 0 |
| `13a2142` | Defer boot-replay drop holes: once the boot stream has examined a record, its drop flags are delivery holes like a heal replay's and defer to one follow-up heal instead of forwarding (measured 2026-11-24: 188 forwards within 5 s of a restart, each a consumer full-folder scan) |
| `1613223` | inotify: `node.AddDir` takes entry types from the directory listing (`File.ReadDir`, d_type) instead of lstat'ing every name; cold walk of 291,137 entries on a btrfs HDD 6m25.7s → 1m43.2s (2026-12-10) |
| `fab8fd9` | Heal log names every root rescan sent without a heal attempt: the synthetic flag after a full consumer channel, and a drop flag without UserDropped (2026-12-11 21:39:18: one of them cost the Mac a full scan, unattributable) |
| `4856f38` | Journal ID reset: a replay start above `FSEventsGetCurrentEventId` (fseventsd restarted its ID space, 2026-12-16: head 27.9M under a 3.54G cursor, 20 h of silently missed changes) forwards one root `EventIdsWrapped` and continues from the head; an undelivered signal keeps the cursor so the next poll retries |
| `16b2be0` | A poll chain with unresolved holes that finds no smaller range for 5 minutes forwards one root rescan and continues from the head (2026-12-22: the range grew from 9.8M to 16.2M IDs in 15 minutes, fseventsd at 73-75% CPU). `MoveSinceEventID` lets a restarted watch start from what its consumer has processed |
| `46e83fe` | Events and poll ticks after an undelivered hole report the start of the hole as their journal ID, so a consumer that persists the highest ID cannot resume past it (2026-12-22: resumed from 842,224,583 with a hole open from 827,236,508) |

## Headline results (in syncthing, on this fork, Oct 2026)

- Boot replay of a 4.17M-event / 5.8-hour FSEvents journal gap: 6 s, no scan.
- Poll mode at 5 s cadence: fseventsd 0.2–3 % CPU / 14–16 MB RSS (was
  104 % / 19.3 GB under event storms with a live stream); zero drop flags
  across 11,877+ poll cycles on a 2.4M-file tree.

## Maintenance

Same model as the syncthing fork: track upstream `main`, rebase this series
per upstream movement, keep the pieces small and in order. If upstream
engages, split into one PR per piece.
