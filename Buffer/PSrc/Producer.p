// Producer: batch PUT then manifest append, ack after the CAS succeeds.
//
// Models (opendata-go @ 04f46c2):
//   - buffer/producer.go putWithRetry (~787-822): unconditional PUT of the batch
//     object, up to putAttempts tries; failure -> batch not acked, producer
//     continues with the next batch.
//   - buffer/producer.go casWithRetry (~933-954): outer retry of enqueueBatch on
//     non-412 errors, up to casAttempts; exhausted -> producer HALTS (Halted
//     state, ~1201) and the batch's watcher resolves with an error.
//   - buffer/manifest.go enqueueBatch (~317-356): loop { GET manifest
//     (NotFound -> empty, version nil); append item with sequence=next_sequence;
//     PutIfMatch(version) ; ok -> return; 412 -> conflict, loop; other -> error }.
//   - watcherResolver (~1127): ack resolves OK only after the manifest CAS succeeds.
//   - objstore/s3.go SDK retry: modelled in StoreCall (Client.p), sdkAttempts.
// Simplifications: one batch per CAS (no ManifestAppendBatchSize coalescing,
// no pipelining; batches are processed sequentially per producer); no backoff
// delays; crash points are only at step boundaries; a crashed producer does not
// restart.
//
// Fixes (each behind a config flag, default off = current behaviour):
//   dedupOnRetry (A): EnqueueBatch checks, after every manifest read, whether an
//     entry with our loc is already present and if so returns success without
//     appending. Applied on EVERY read (also the first, where it is a no-op), so
//     it covers 412 after a lost reply / late landing, and the outer
//     casWithRetry re-entry. Cost: O(entries) per read; in real code limit the
//     scan to entries with sequence >= next_sequence seen on our first read.
//   ackDeadline (G): >= 0 enables. The producer acks only if the clock at CAS
//     success is at most ackDeadline ticks after the batch's timestamp; else the
//     watcher resolves with an error (caller retries; retry not modelled) and nothing is announced.
//     Must be < GC grace.

event eProducerDone: int;

type tProducerCfg = (pid: int, store: machine, clock: machine, driver: machine,
                     numBatches: int, canCrash: bool, sdkAttempts: int,
                     putAttempts: int, casAttempts: int,
                     dedupOnRetry: bool, ackDeadline: int);

machine Producer {
    var cfg: tProducerCfg;

    start state Init {
        entry (c: tProducerCfg) {
            cfg = c;
            goto Run;
        }
    }

    state Run {
        entry {
            var i: int;
            var t: int;
            var loc: int;
            var ok: bool;
            var now: int;

            i = 0;
            while (i < cfg.numBatches) {
                // Batch "encoded": allocate unique ULID-like location; register in-flight.
                t = ClockNow(this, cfg.clock, true, cfg.pid);
                loc = mkLoc(t, cfg.pid, i);
                CrashPoint();

                ok = PutWithRetry(loc);
                if (ok) {
                    CrashPoint();
                    ok = CasWithRetry(loc);
                    if (!ok) {
                        // Manifest CAS budget exhausted: producer HALTS, batch not acked.
                        send cfg.clock, eClockRelease, cfg.pid;
                        send cfg.driver, eProducerDone, cfg.pid;
                        return;
                    }
                    send cfg.clock, eClockRelease, cfg.pid;
                    CrashPoint();
                    if (cfg.ackDeadline >= 0) {
                        now = ClockNow(this, cfg.clock, false, -1);
                        if (now - t > cfg.ackDeadline) {
                            // Too late to ack safely: error to the caller, not acked.
                            i = i + 1;
                            continue;
                        }
                    }
                    announce eAcked, loc;
                } else {
                    send cfg.clock, eClockRelease, cfg.pid;
                }
                i = i + 1;
            }
            send cfg.driver, eProducerDone, cfg.pid;
        }
    }

    fun CrashPoint() {
        if (cfg.canCrash && $) {
            send cfg.clock, eClockRelease, cfg.pid;
            send cfg.driver, eProducerDone, cfg.pid;
            raise halt;
        }
    }

    fun PutWithRetry(loc: int): bool {
        var a: int;
        var r: tStoreResp;
        a = 0;
        while (a < cfg.putAttempts) {
            r = StoreCall(this, cfg.store, OP_PUT, loc, (loc=loc,), 0, noTag(), cfg.sdkAttempts);
            if (r.status == ST_OK) { return true; }
            a = a + 1;
        }
        return false;
    }

    fun CasWithRetry(loc: int): bool {
        var a: int;
        a = 0;
        while (a < cfg.casAttempts) {
            if (EnqueueBatch(loc)) { return true; }
            a = a + 1;
        }
        return false;
    }

    fun EnqueueBatch(loc: int): bool {
        var rm: (m: tManifest, version: int);
        var m: tManifest;
        var w: tStoreResp;
        var e: tEntry;
        while (true) {
            rm = ReadManifest(this, cfg.store);
            m = rm.m;
            if (cfg.dedupOnRetry) {
                foreach (e in m.entries) {
                    if (e.loc == loc) { return true; }   // our earlier attempt landed
                }
            }
            m.entries += (sizeof(m.entries), (sn=m.nextSeq, loc=loc));
            m.nextSeq = m.nextSeq + 1;
            CrashPoint();
            w = StoreCall(this, cfg.store, OP_PUT_IF, manifestKey(), m, rm.version,
                          (kind=kProducer(), epoch=0), cfg.sdkAttempts);
            if (w.status == ST_OK) { return true; }
            if (w.status == ST_PRECOND) { continue; }   // conflict: re-read (re-append unless dedupOnRetry finds loc)
            return false;                               // storage error
        }
        return false;
    }
}
