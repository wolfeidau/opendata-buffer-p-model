// NoDuplicateDelivery (safety): the downstream log never contains the same batch
// location twice. This is the delivery-level guarantee; NoDuplicateEntry (manifest
// level) is stricter and cannot be guaranteed once the consumer may dequeue an
// entry between a producer's lost-reply CAS and its re-read.
spec NoDuplicateDelivery observes eLogged {
    var seen: set[int];

    start state Observing {
        on eLogged do (p: (epoch: int, loc: int, sn: int)) {
            assert !(p.loc in seen),
                format("batch {0} delivered to the downstream log twice (again as sequence {1})", p.loc, p.sn);
            seen += (p.loc);
        }
    }
}
