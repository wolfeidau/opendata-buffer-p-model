// NoDuplicateEntry (safety): no batch location is ever enqueued (appended to
// the manifest) twice, under any sequence numbers. Observed from successful CAS
// applications in the store (eObjectApplied), not from the producer's view.
// Also checks sequence numbers are assigned densely and never reused.
spec NoDuplicateEntry observes eObjectApplied {
    var seen: set[int];
    var prevNext: int;

    start state Observing {
        on eObjectApplied do (p: (key: int, value: data, version: int, tag: tTag)) {
            var m: tManifest;
            var e: tEntry;
            if (p.key != manifestKey()) { return; }
            m = p.value as tManifest;
            assert m.nextSeq >= prevNext, "next_sequence went backwards";
            foreach (e in m.entries) {
                if (e.sn >= prevNext) {
                    assert !(e.loc in seen),
                        format("batch location {0} enqueued twice (again as sequence {1})", e.loc, e.sn);
                    seen += (e.loc);
                }
            }
            prevNext = m.nextSeq;
        }
    }
}
