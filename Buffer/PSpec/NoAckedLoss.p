// NoAckedLoss.
//  Safety: GC never deletes a batch object that was acked but is not yet in the
//          downstream log (RFC 0001 "Delivery guarantees").
//  Liveness: every acked batch is eventually in the downstream log (hot while
//          some acked batch is not yet logged; the test keeps a consumer running).
// Acks are announced by producers after a successful manifest CAS; log
// contents are announced by the Log machine.
spec NoAckedLoss observes eAcked, eLogged, eObjectDeleted {
    var acked: set[int];
    var logged: set[int];
    var hotNow: bool;

    start cold state Idle {
        on eAcked do (loc: int) { OnAcked(loc); }
        on eLogged do (p: (epoch: int, loc: int, sn: int)) { OnLogged(p.loc); }
        on eObjectDeleted do (key: int) { OnDeleted(key); }
    }

    hot state Pending {
        on eAcked do (loc: int) { OnAcked(loc); }
        on eLogged do (p: (epoch: int, loc: int, sn: int)) { OnLogged(p.loc); }
        on eObjectDeleted do (key: int) { OnDeleted(key); }
    }

    fun OnAcked(loc: int) {
        acked += (loc);
        Refresh();
    }

    fun OnLogged(loc: int) {
        logged += (loc);
        Refresh();
    }

    fun OnDeleted(key: int) {
        assert !(key in acked) || (key in logged),
            format("GC deleted acked batch {0} before it reached the downstream log", key);
    }

    fun Refresh() {
        var l: int;
        var pending: bool;
        pending = false;
        foreach (l in acked) {
            if (!(l in logged)) { pending = true; }
        }
        if (pending && !hotNow) { hotNow = true; goto Pending; }
        if (!pending && hotNow) { hotNow = false; goto Idle; }
    }
}
