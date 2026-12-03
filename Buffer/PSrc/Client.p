// Store client helpers.
//
// Models: opendata-go objstore/s3.go using the aws-sdk-go-v2 default retryer
// (standard mode, 3 attempts). On any error (connection reset, timeout, 5xx)
// the SDK resends the SAME request (same key, body, If-Match etag). A 412 is
// not retried. This is the mechanism behind the duplicate-manifest-entry bug:
// if the first send was applied but its reply lost, the resend returns 412.
// Simplification: no backoff; resends are immediate.

fun StoreCall(me: machine, store: machine, op: tOp, key: int, value: data,
              expectedVersion: int, tag: tTag, attempts: int): tStoreResp {
    var i: int;
    var resp: tStoreResp;
    i = 0;
    while (i < attempts) {
        send store, eStoreReq, (sender=me, op=op, key=key, value=value,
                                expectedVersion=expectedVersion, tag=tag);
        receive {
            case eStoreResp: (r: tStoreResp) { resp = r; }
        }
        if (resp.status != ST_ERR) {
            return resp;
        }
        i = i + 1;
    }
    return resp;
}

// GET of the manifest; NOT_FOUND -> empty manifest at version 0 (If-None-Match create).
// Models opendata-go buffer/manifest.go readManifest and queue.rs ManifestStore::read.
fun ReadManifest(me: machine, store: machine): (m: tManifest, version: int) {
    var r: tStoreResp;
    var empty: tManifest;
    r = StoreCall(me, store, OP_GET, manifestKey(), null, 0, noTag(), 1);
    if (r.status == ST_NOT_FOUND) {
        return (m=empty, version=0);
    }
    assert r.status == ST_OK;
    return (m=r.value as tManifest, version=r.version);
}
