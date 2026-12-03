// GCSafe (safety): GC never deletes a batch object that is referenced in the
// manifest, or that is referenced at any later point (an entry that points at
// an already-deleted object). Also flags a consumer finding a referenced batch
// missing.
spec GCSafe observes eObjectApplied, eObjectDeleted, eFetchMissing {
    var inManifest: set[int];
    var deleted: set[int];

    start state Observing {
        on eObjectApplied do (p: (key: int, value: data, version: int, tag: tTag)) {
            var m: tManifest;
            var e: tEntry;
            if (p.key != manifestKey()) { return; }
            m = p.value as tManifest;
            inManifest = default(set[int]);
            foreach (e in m.entries) {
                assert !(e.loc in deleted),
                    format("manifest references already-deleted batch {0}", e.loc);
                inManifest += (e.loc);
            }
        }
        on eObjectDeleted do (key: int) {
            if (key < 0) { return; }
            assert !(key in inManifest), format("GC deleted batch {0} referenced in the manifest", key);
            deleted += (key);
        }
        on eFetchMissing do (loc: int) {
            assert false, format("consumer cannot fetch referenced batch {0}", loc);
        }
    }
}
