// Consumer: epoch-fenced reader of the manifest, writes (batch, sequence) to
// the downstream log, then dequeues.
//
// Models:
//   - opendata buffer/src/queue.rs QueueConsumer (initialize ~699: CAS epoch+1;
//     descriptors_after ~744: fenced if manifest.epoch != local epoch;
//     dequeue ~791: loop { read; fenced check; remove sequence <= n; CAS;
//     412 -> retry }).
//   - buffer/src/consumer.rs Consumer::with_object_store (~125: initialize, then
//     dequeue(last_acked) from the stored sequence, then spawn GC), ack
//     (dequeues every DEQUEUE_INTERVAL acks), flush (dequeue on close).
//   - RFC 0001 "Consumer" and "Delivery guarantees": downstream write of
//     (data, sequence) is atomic and writer-fenced; resume from stored sequence.
// skipMissing (GM): an entry whose batch object is missing is skipped
// instead of wedging the consumer. Only sound together with Producer ackDeadline < GC grace.
// Simplifications: one entry per step; the log writer epoch = manifest epoch;
// dequeueEvery defaults to 2 (real: 100) to exercise "logged but not yet dequeued"; a
// storage error on initialize/dequeue is retried (real code returns the error
// to the caller, who would retry/restart); crash points at step boundaries;
// the supervisor (Driver) starts at most one replacement consumer after a
// crash; consumer stops (flushing) once told to stop and the queue is idle.

event eStop;
event eStep;
event eConsumerCrashed: int;

type tConsumerCfg = (id: int, store: machine, clock: machine, log: machine,
                     driver: machine, canCrash: bool, sdkAttempts: int,
                     dequeueEvery: int, gcOn: bool, gcGrace: int, gcRounds: int,
                     skipMissing: bool);

machine Consumer {
    var cfg: tConsumerCfg;
    var myEpoch: int;
    var cursor: int;
    var ackCount: int;
    var stopping: bool;
    var gc: machine;

    start state Init {
        defer eStop;
        entry (c: tConsumerCfg) {
            var lr: (ok: bool, lastSeq: int);
            cfg = c;
            cursor = -1;
            Initialize();
            CrashPoint();
            // Open the downstream writer (fences older consumers there), read stored sequence.
            send cfg.log, eLogOpen, (sender=this, epoch=myEpoch);
            receive {
                case eLogOpenResp: (r: (ok: bool, lastSeq: int)) { lr = r; }
            }
            if (!lr.ok) { Stop(false); return; }
            cursor = lr.lastSeq;
            if (cursor >= 0) {
                if (!DequeueThrough(cursor)) { Stop(false); return; }
            }
            if (cfg.gcOn) {
                gc = new GarbageCollector((store=cfg.store, clock=cfg.clock, grace=cfg.gcGrace, rounds=cfg.gcRounds));
            }
            goto Run;
        }
    }

    state Run {
        entry { send this, eStep; }
        on eStop do { stopping = true; }
        on eStep do { Step(); }
    }

    fun Step() {
        var rm: (m: tManifest, version: int);
        var e: tEntry;
        var found: bool;
        var next: tEntry;
        var b: tStoreResp;
        var lr: bool;

        rm = ReadManifest(this, cfg.store);
        if (rm.m.epoch != myEpoch) { Stop(false); return; }   // Fenced
        foreach (e in rm.m.entries) {
            if (!found && e.sn > cursor) { next = e; found = true; }
        }
        if (!found) {
            if (stopping) { Stop(true); return; }
            send this, eStep;
            return;
        }
        CrashPoint();
        b = StoreCall(this, cfg.store, OP_GET, next.loc, null, 0, noTag(), 1);
        if (b.status != ST_OK && cfg.skipMissing) {
            // Fix GM: with ackDeadline < gcGrace a batch that GC deleted was never
            // acked (its late entry is dangling), so skipping the entry loses nothing.
            cursor = next.sn;
            send this, eStep;
            return;
        }
        if (b.status != ST_OK) {
            // Models wedging on the dangling entry: halting stops progress on later
            // entries so NoAckedLoss catches the liveness violation at quiescence.
            announce eFetchMissing, next.loc;
            Stop(false);
            return;
        }
        CrashPoint();
        send cfg.log, eLogAppend, (sender=this, epoch=myEpoch, loc=next.loc, sn=next.sn);
        receive {
            case eLogAppendResp: (ok: bool) { lr = ok; }
        }
        if (!lr) { Stop(false); return; }
        cursor = next.sn;
        ackCount = ackCount + 1;
        CrashPoint();
        if (ackCount % cfg.dequeueEvery == 0) {
            if (!DequeueThrough(cursor)) { Stop(false); return; }
        }
        send this, eStep;
    }

    // Stop the consumer; flush = dequeue through the last logged sequence first.
    fun Stop(flush: bool) {
        if (flush && cursor >= 0) {
            if (!DequeueThrough(cursor)) { StopGc(); raise halt; }
        }
        StopGc();
        raise halt;
    }

    fun StopGc() {
        if (cfg.gcOn && gc != null) { send gc, halt; }
    }

    fun CrashPoint() {
        if (cfg.canCrash && $) {
            StopGc();
            send cfg.driver, eConsumerCrashed, cfg.id;
            raise halt;
        }
    }

    // QueueConsumer::initialize: bump epoch via CAS; retry on conflict/error.
    fun Initialize() {
        var rm: (m: tManifest, version: int);
        var m: tManifest;
        var w: tStoreResp;
        while (true) {
            rm = ReadManifest(this, cfg.store);
            m = rm.m;
            m.epoch = m.epoch + 1;
            w = StoreCall(this, cfg.store, OP_PUT_IF, manifestKey(), m, rm.version,
                          (kind=kConsumerInit(), epoch=m.epoch), cfg.sdkAttempts);
            if (w.status == ST_OK) { myEpoch = m.epoch; return; }
        }
    }

    // QueueConsumer::dequeue: returns false if fenced.
    fun DequeueThrough(n: int): bool {
        var rm: (m: tManifest, version: int);
        var m: tManifest;
        var kept: seq[tEntry];
        var e: tEntry;
        var w: tStoreResp;
        while (true) {
            rm = ReadManifest(this, cfg.store);
            m = rm.m;
            if (m.epoch != myEpoch) { return false; }
            kept = default(seq[tEntry]);
            foreach (e in m.entries) {
                if (e.sn > n) { kept += (sizeof(kept), e); }
            }
            m.entries = kept;
            w = StoreCall(this, cfg.store, OP_PUT_IF, manifestKey(), m, rm.version,
                          (kind=kConsumerDequeue(), epoch=myEpoch), cfg.sdkAttempts);
            if (w.status == ST_OK) { return true; }
        }
        return true;
    }
}
