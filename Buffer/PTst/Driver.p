// Test harness: builds the system, supervises consumers, signals shutdown.
//
// Shutdown: when every producer has finished (done, halted or crashed) the
// driver sends eStop to all consumers; a consumer stops once it sees the queue
// idle, so every schedule terminates and liveness can be checked at quiescence.
// Supervisor: if consumer 0 crashes, one replacement consumer (no crash) is
// started (models an operator/orchestrator restart).

type tSysCfg = (numProducers: int, numBatches: int, numConsumers: int,
                faults: tFaultCfg, sdkAttempts: int, putAttempts: int, casAttempts: int,
                producerCrash: bool, consumerCrash: bool,
                gcOn: bool, gcGrace: int, gcRounds: int, maxTime: int, gate: bool,
                dequeueEvery: int,
                dedupOnRetry: bool, consumerDedup: bool, ackDeadline: int,
                skipMissing: bool);  // ackDeadline -1 = off

machine Driver {
    var cfg: tSysCfg;
    var store: machine;
    var clock: machine;
    var log: machine;
    var consumers: seq[machine];
    var producersDone: int;
    var stopping: bool;
    var nextConsumerId: int;

    start state Init {
        entry (c: tSysCfg) {
            var i: int;
            cfg = c;
            store = new ObjectStore(cfg.faults);
            clock = new Clock((maxTime=cfg.maxTime, grace=cfg.gcGrace, gate=cfg.gate));
            log = new Log(cfg.consumerDedup);
            i = 0;
            while (i < cfg.numProducers) {
                new Producer((pid=i, store=store, clock=clock, driver=this,
                              numBatches=cfg.numBatches,
                              canCrash=(cfg.producerCrash && i == 0),
                              sdkAttempts=cfg.sdkAttempts, putAttempts=cfg.putAttempts,
                              casAttempts=cfg.casAttempts,
                              dedupOnRetry=cfg.dedupOnRetry, ackDeadline=cfg.ackDeadline));
                i = i + 1;
            }
            i = 0;
            while (i < cfg.numConsumers) {
                StartConsumer(cfg.consumerCrash && i == 0);
                i = i + 1;
            }
            goto Supervising;
        }
    }

    state Supervising {
        on eProducerDone do (pid: int) {
            var c: machine;
            producersDone = producersDone + 1;
            if (producersDone == cfg.numProducers) {
                stopping = true;
                foreach (c in consumers) { send c, eStop; }
            }
        }
        on eConsumerCrashed do (id: int) {
            var m: machine;
            m = StartConsumer(false);
            if (stopping) { send m, eStop; }
        }
    }

    fun StartConsumer(canCrash: bool): machine {
        var m: machine;
        m = new Consumer((id=nextConsumerId, store=store, clock=clock, log=log, driver=this,
                          canCrash=canCrash, sdkAttempts=cfg.sdkAttempts,
                          dequeueEvery=cfg.dequeueEvery, gcOn=cfg.gcOn,
                          gcGrace=cfg.gcGrace, gcRounds=cfg.gcRounds,
                          skipMissing=cfg.skipMissing));
        nextConsumerId = nextConsumerId + 1;
        consumers += (sizeof(consumers), m);
        return m;
    }
}
