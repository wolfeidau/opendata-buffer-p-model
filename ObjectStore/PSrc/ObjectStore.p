// Adapted from nvartolomei/oswald p/ at fb1d190, MIT licence.
//
// Models: S3-style object store as used by opendata-go objstore/s3.go
//   Get / Put / PutIfMatch (If-Match etag, or If-None-Match for create) / List / Delete.
// Changes vs. the OSWALD store:
//   - int keys (batch locations are unique ints; the manifest is key -1)
//   - explicit status codes (OK / NOT_FOUND / PRECOND / ERR) instead of a bool
//   - List and Delete-announce
//   - bounded, nondeterministic network fault injection on mutating requests
//     (Put, PutIfMatch), enabled per test case via tFaultCfg:
//       lostReply   request applied, caller gets ERR (connection reset)
//       plainFail   request NOT applied, caller gets ERR
//       lateLanding caller gets ERR (timeout) now; request is applied later
//                   (after a nondeterministic number of re-queues)
//     Client resend of the same request (SDK retry) lives in the client helper
//     (StoreCall in Buffer/PSrc/Client.p), not here.
// Simplifications: Get/List/Delete are never faulted; versions are per-key
// integers (0 = does not exist), not opaque ETags; values are `data`.

enum tOp { OP_GET, OP_PUT, OP_PUT_IF, OP_LIST, OP_DELETE }
enum tStatus { ST_OK, ST_NOT_FOUND, ST_PRECOND, ST_ERR }

// Instrumentation only (not visible to the store logic): who issued a write,
// announced with the applied update so specs can attribute it.
type tTag = (kind: int, epoch: int);

// expectedVersion for OP_PUT_IF: 0 = create only (If-None-Match), >0 = If-Match.
type tStoreReq = (sender: machine, op: tOp, key: int, value: data, expectedVersion: int, tag: tTag);
type tStoreResp = (status: tStatus, value: data, version: int, ids: seq[int]);

event eStoreReq: tStoreReq;
event eStoreResp: tStoreResp;
event eLateApply: (req: tStoreReq, rounds: int);

// Announced when a put is applied (not when the caller sees the reply).
event eObjectApplied: (key: int, value: data, version: int, tag: tTag);
event eObjectDeleted: int;

type tFaultCfg = (lostReply: bool, plainFail: bool, lateLanding: bool, maxFaults: int);

type tValue = (body: data, version: int);

machine ObjectStore {
    var objects: map[int, tValue];
    var cfg: tFaultCfg;
    var faultsUsed: int;

    start state Init {
        entry (c: tFaultCfg) {
            cfg = c;
            goto Serving;
        }
    }

    state Serving {
        on eStoreReq do (r: tStoreReq) {
            var classes: seq[int];
            var cls: int;
            var resp: tStoreResp;

            if ((r.op == OP_PUT || r.op == OP_PUT_IF) && faultsUsed < cfg.maxFaults) {
                if (cfg.lostReply) { classes += (sizeof(classes), 0); }
                if (cfg.plainFail) { classes += (sizeof(classes), 1); }
                if (cfg.lateLanding) { classes += (sizeof(classes), 2); }
                if (sizeof(classes) > 0 && $) {
                    faultsUsed = faultsUsed + 1;
                    cls = choose(classes);
                    if (cls == 0) {
                        resp = Apply(r);
                    } else if (cls == 2) {
                        send this, eLateApply, (req=r, rounds=3);
                    }
                    send r.sender, eStoreResp, (status=ST_ERR, value=null, version=0, ids=default(seq[int]));
                    return;
                }
            }
            resp = Apply(r);
            send r.sender, eStoreResp, resp;
        }

        on eLateApply do (l: (req: tStoreReq, rounds: int)) {
            var resp: tStoreResp;
            if (l.rounds > 0 && $) {
                send this, eLateApply, (req=l.req, rounds=l.rounds - 1);
            } else {
                resp = Apply(l.req);
            }
        }
    }

    fun Apply(r: tStoreReq): tStoreResp {
        var cur: tValue;
        var k: int;
        var ks: seq[int];
        var none: seq[int];

        if (r.op == OP_GET) {
            if (r.key in objects) {
                cur = objects[r.key];
                return (status=ST_OK, value=cur.body, version=cur.version, ids=none);
            }
            return (status=ST_NOT_FOUND, value=null, version=0, ids=none);
        }
        if (r.op == OP_LIST) {
            foreach (k in keys(objects)) { ks += (sizeof(ks), k); }
            return (status=ST_OK, value=null, version=0, ids=ks);
        }
        if (r.op == OP_DELETE) {
            objects -= (r.key);
            announce eObjectDeleted, r.key;
            return (status=ST_OK, value=null, version=0, ids=none);
        }
        // OP_PUT / OP_PUT_IF
        if (r.key in objects) {
            cur = objects[r.key];
            if (r.op == OP_PUT || cur.version == r.expectedVersion) {
                objects[r.key] = (body=r.value, version=cur.version + 1);
                announce eObjectApplied, (key=r.key, value=r.value, version=cur.version + 1, tag=r.tag);
                return (status=ST_OK, value=null, version=cur.version + 1, ids=none);
            }
            return (status=ST_PRECOND, value=null, version=cur.version, ids=none);
        }
        if (r.op == OP_PUT || r.expectedVersion == 0) {
            objects[r.key] = (body=r.value, version=1);
            announce eObjectApplied, (key=r.key, value=r.value, version=1, tag=r.tag);
            return (status=ST_OK, value=null, version=1, ids=none);
        }
        return (status=ST_PRECOND, value=null, version=0, ids=none);
    }
}
