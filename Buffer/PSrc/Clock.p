// Logical clock for ULID timestamps and the GC grace period.
//
// Models: wall-clock time in opendata buffer (ULID timestamp in the batch file
// name; gc.rs `now`, `gc_grace_period`). Simplification: time only advances
// when someone reads the clock with advance=true (nondeterministic, bounded
// by maxTime).
//
// Environment assumption (the "grace gate"): GC's grace period is only safe if
// every producer's put->manifest-append window is shorter than the grace
// period. The clock enforces this by refusing to advance so far that an
// in-flight batch (registered by its producer) would be at least `grace` old.
// gate=false removes the assumption (tcGCStall demonstrates the hazard).

event eClockGet: (sender: machine, advance: bool, regPid: int);
event eClockNow: int;
event eClockRelease: int;

machine Clock {
    var now: int;
    var maxTime: int;
    var grace: int;
    var gate: bool;
    var inFlight: map[int, int];

    start state Init {
        entry (c: (maxTime: int, grace: int, gate: bool)) {
            maxTime = c.maxTime;
            grace = c.grace;
            gate = c.gate;
            goto Serving;
        }
    }

    state Serving {
        on eClockGet do (r: (sender: machine, advance: bool, regPid: int)) {
            if (r.advance && now < maxTime && CanAdvance() && $) {
                now = now + 1;
            }
            if (r.regPid >= 0) {
                inFlight[r.regPid] = now;
            }
            send r.sender, eClockNow, now;
        }
        on eClockRelease do (pid: int) {
            inFlight -= (pid);
        }
    }

    fun CanAdvance(): bool {
        var p: int;
        if (!gate) { return true; }
        foreach (p in keys(inFlight)) {
            if (now + 1 - inFlight[p] >= grace) { return false; }
        }
        return true;
    }
}

fun ClockNow(me: machine, clock: machine, advance: bool, regPid: int): int {
    var t: int;
    send clock, eClockGet, (sender=me, advance=advance, regPid=regPid);
    receive {
        case eClockNow: (x: int) { t = x; }
    }
    return t;
}
