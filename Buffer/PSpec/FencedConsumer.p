// FencedConsumer (safety): a consumer with a stale epoch never successfully
//  - dequeues: every applied dequeue CAS carries the epoch that is current in
//    the manifest at application time (checked in the store, so it also covers
//    delayed/late-landing and resent requests);
//  - writes to the downstream log: log writes are accepted only at an epoch >=
//    the highest epoch whose writer has been opened (SlateDB writer fencing).
// Also: the manifest epoch never decreases, and only consumer-init changes it.
spec FencedConsumer observes eObjectApplied, eLogged, eLogOpened {
    var manifestEpoch: int;
    var logEpoch: int;

    start state Observing {
        on eObjectApplied do (p: (key: int, value: data, version: int, tag: tTag)) {
            var m: tManifest;
            if (p.key != manifestKey()) { return; }
            m = p.value as tManifest;
            if (p.tag.kind == kConsumerDequeue()) {
                assert p.tag.epoch == manifestEpoch,
                    format("stale consumer (epoch {0}) dequeued; manifest epoch is {1}", p.tag.epoch, manifestEpoch);
            }
            if (p.tag.kind != kConsumerInit()) {
                assert m.epoch == manifestEpoch, "epoch changed by a non-init write";
            }
            assert m.epoch >= manifestEpoch, "manifest epoch decreased";
            manifestEpoch = m.epoch;
        }
        on eLogOpened do (e: int) {
            assert e >= logEpoch;
            logEpoch = e;
        }
        on eLogged do (p: (epoch: int, loc: int, sn: int)) {
            assert p.epoch >= logEpoch,
                format("stale consumer (epoch {0}) wrote to log; log epoch is {1}", p.epoch, logEpoch);
        }
    }
}
