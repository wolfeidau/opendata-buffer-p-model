// Abstract downstream log (opendata log / SlateDB, writer-fenced).
//
// Models: RFC 0001 "Delivery guarantees": the consumer atomically writes
// (batch data, sequence) to the downstream log and resumes from the stored
// sequence after failure. SlateDB is writer-fenced: opening a writer at a
// higher epoch fences older writers.
// consumerDedup (B): the log remembers appended batch locations (real: a bounded
// window of recent locations stored atomically with the sequence). An append for
// a known location is not written again; the sequence still advances and the
// caller gets OK (so it dequeues the duplicate entry). The model window is
// unbounded. Epoch fencing is checked before the dedup check.
// Simplifications: the log is one machine; data is the batch location only;
// the writer epoch is the consumer's manifest epoch; no faults.

event eLogOpen: (sender: machine, epoch: int);
event eLogOpenResp: (ok: bool, lastSeq: int);
event eLogAppend: (sender: machine, epoch: int, loc: int, sn: int);
event eLogAppendResp: bool;

machine Log {
    var epoch: int;
    var lastSeq: int;
    var locs: seq[int];
    var dedup: bool;
    var seen: set[int];

    start state Init {
        entry (d: bool) {
            dedup = d;
            lastSeq = -1;
            goto Serving;
        }
    }

    state Serving {
        on eLogOpen do (r: (sender: machine, epoch: int)) {
            if (r.epoch < epoch) {
                send r.sender, eLogOpenResp, (ok=false, lastSeq=-1);
            } else {
                epoch = r.epoch;
                announce eLogOpened, epoch;
                send r.sender, eLogOpenResp, (ok=true, lastSeq=lastSeq);
            }
        }
        on eLogAppend do (r: (sender: machine, epoch: int, loc: int, sn: int)) {
            if (r.epoch < epoch) {
                send r.sender, eLogAppendResp, false;
            } else if (dedup && r.loc in seen) {
                lastSeq = r.sn;
                send r.sender, eLogAppendResp, true;
            } else {
                seen += (r.loc);
                locs += (sizeof(locs), r.loc);
                lastSeq = r.sn;
                announce eLogged, (epoch=r.epoch, loc=r.loc, sn=r.sn);
                send r.sender, eLogAppendResp, true;
            }
        }
    }
}
