// Garbage collector for orphaned/consumed batch objects.
//
// Models: opendata buffer/src/gc.rs collect_once (lines ~45-110): snapshot the
// manifest, LIST batch files, delete files that are (a) older than the oldest
// manifest entry's ULID timestamp (if the manifest is non-empty), (b) older
// than the grace period, and (c) not referenced in the snapshot. RFC 0001
// "Garbage Collection".
// Simplifications: `now` and timestamps are logical (Clock.p); bounded number
// of rounds, no interval; deletes are individual requests; Delete never fails.

event eGcRound;

machine GarbageCollector {
    var store: machine;
    var clock: machine;
    var grace: int;
    var rounds: int;

    start state Init {
        entry (c: (store: machine, clock: machine, grace: int, rounds: int)) {
            store = c.store;
            clock = c.clock;
            grace = c.grace;
            rounds = c.rounds;
            send this, eGcRound;
            goto Running;
        }
    }

    state Running {
        on eGcRound do {
            CollectOnce();
            rounds = rounds - 1;
            if (rounds > 0) { send this, eGcRound; }
        }
    }

    fun CollectOnce() {
        var now: int;
        var rm: (m: tManifest, version: int);
        var listed: tStoreResp;
        var inManifest: set[int];
        var oldest: int;
        var haveOldest: bool;
        var e: tEntry;
        var k: int;
        var toDelete: seq[int];
        var r: tStoreResp;

        now = ClockNow(this, clock, true, -1);
        rm = ReadManifest(this, store);
        foreach (e in rm.m.entries) {
            inManifest += (e.loc);
            if (!haveOldest || locTs(e.loc) < oldest) {
                oldest = locTs(e.loc);
                haveOldest = true;
            }
        }
        r = StoreCall(this, store, OP_LIST, 0, null, 0, noTag(), 1);
        foreach (k in r.ids) {
            if (k < 0) { continue; }                          // not a .batch file
            if (haveOldest && locTs(k) >= oldest) { continue; } // possibly in-flight enqueue
            if (now - locTs(k) < grace) { continue; }           // younger than grace
            if (k in inManifest) { continue; }                  // still needed
            toDelete += (sizeof(toDelete), k);
        }
        foreach (k in toDelete) {
            r = StoreCall(this, store, OP_DELETE, k, null, 0, noTag(), 1);
        }
    }
}
