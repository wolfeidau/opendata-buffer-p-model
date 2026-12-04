// Test cases. Common bounds: 2 producers x 3 batches, 1-2 consumers.
// Each test enables one fault class (or one scenario); see README.md.

fun baseCfg(): tSysCfg {
    return (numProducers=2, numBatches=3, numConsumers=1,
            faults=(lostReply=false, plainFail=false, lateLanding=false, maxFaults=0),
            sdkAttempts=3, putAttempts=2, casAttempts=3,
            producerCrash=false, consumerCrash=false,
            gcOn=false, gcGrace=2, gcRounds=4, maxTime=3, gate=true,
            dequeueEvery=2,
            dedupOnRetry=false, consumerDedup=false, ackDeadline=-1,
            skipMissing=false);
}

machine TcNoFaults {
    start state Init { entry { new Driver(baseCfg()); } }
}

// Lost reply + SDK resend of the same If-Match PUT on the manifest. EXPECTED: NoDuplicateEntry violated.
machine TcLostReplySdkRetry {
    start state Init {
        entry {
            var c: tSysCfg;
            c = baseCfg();
            c.faults = (lostReply=true, plainFail=false, lateLanding=false, maxFaults=1);
            new Driver(c);
        }
    }
}

machine TcPlainFailures {
    start state Init {
        entry {
            var c: tSysCfg;
            c = baseCfg();
            c.faults = (lostReply=false, plainFail=true, lateLanding=false, maxFaults=2);
            new Driver(c);
        }
    }
}

machine TcLateLanding {
    start state Init {
        entry {
            var c: tSysCfg;
            c = baseCfg();
            c.faults = (lostReply=false, plainFail=false, lateLanding=true, maxFaults=1);
            new Driver(c);
        }
    }
}

machine TcProducerCrash {
    start state Init {
        entry {
            var c: tSysCfg;
            c = baseCfg();
            c.producerCrash = true;
            new Driver(c);
        }
    }
}

machine TcConsumerTakeover {
    start state Init {
        entry {
            var c: tSysCfg;
            c = baseCfg();
            c.numConsumers = 2;
            c.consumerCrash = true;
            new Driver(c);
        }
    }
}

// GC on, producer crash leaves orphans, time advances; grace gate holds.
machine TcGC {
    start state Init {
        entry {
            var c: tSysCfg;
            c = baseCfg();
            c.gcOn = true;
            c.producerCrash = true;
            new Driver(c);
        }
    }
}

// GC on without the "producer window < grace" assumption. EXPECTED: GCSafe violated (and NoAckedLoss if acked; sanity check that GC is not vacuous).
machine TcGCStall {
    start state Init {
        entry {
            var c: tSysCfg;
            c = baseCfg();
            c.gcOn = true;
            c.gate = false;
            new Driver(c);
        }
    }
}


// Fix A only, consumer dequeues every ack (creates the dequeue race).
machine TcFixALostReply {
    start state Init {
        entry {
            var c: tSysCfg;
            c = baseCfg();
            c.faults = (lostReply=true, plainFail=false, lateLanding=false, maxFaults=1);
            c.dedupOnRetry = true;
            c.dequeueEvery = 1;
            new Driver(c);
        }
    }
}

// Fix A only, late landing, dequeue every ack.
machine TcFixALateLanding {
    start state Init {
        entry {
            var c: tSysCfg;
            c = baseCfg();
            c.faults = (lostReply=false, plainFail=false, lateLanding=true, maxFaults=1);
            c.dedupOnRetry = true;
            c.dequeueEvery = 1;
            new Driver(c);
        }
    }
}

// Fixes A+B, lost reply, dequeue every ack.
machine TcFixABLostReply {
    start state Init {
        entry {
            var c: tSysCfg;
            c = baseCfg();
            c.faults = (lostReply=true, plainFail=false, lateLanding=false, maxFaults=1);
            c.dedupOnRetry = true;
            c.consumerDedup = true;
            c.dequeueEvery = 1;
            new Driver(c);
        }
    }
}

// Fixes A+B, late landing, dequeue every ack.
machine TcFixABLateLanding {
    start state Init {
        entry {
            var c: tSysCfg;
            c = baseCfg();
            c.faults = (lostReply=false, plainFail=false, lateLanding=true, maxFaults=1);
            c.dedupOnRetry = true;
            c.consumerDedup = true;
            c.dequeueEvery = 1;
            new Driver(c);
        }
    }
}

// Fixes A+B, lost replies, consumer 0 may crash, 2 consumers race.
machine TcFixABTakeover {
    start state Init {
        entry {
            var c: tSysCfg;
            c = baseCfg();
            c.faults = (lostReply=true, plainFail=false, lateLanding=false, maxFaults=2);
            c.dedupOnRetry = true;
            c.consumerDedup = true;
            c.numConsumers = 2;
            c.consumerCrash = true;
            c.dequeueEvery = 1;
            new Driver(c);
        }
    }
}

// Fix G only, GC on, no grace gate.
machine TcFixGStall {
    start state Init {
        entry {
            var c: tSysCfg;
            c = baseCfg();
            c.gcOn = true;
            c.gate = false;
            c.ackDeadline = 1;
            new Driver(c);
        }
    }
}

// Fix G + GM: ackDeadline plus consumer skipping dangling entries.
machine TcFixGMStall {
    start state Init {
        entry {
            var c: tSysCfg;
            c = baseCfg();
            c.gcOn = true;
            c.gate = false;
            c.ackDeadline = 1;
            c.skipMissing = true;
            new Driver(c);
        }
    }
}

// Fixes A+B+G+GM; lost reply + late landing + producer/consumer crash + GC without gate.
machine TcFixAll {
    start state Init {
        entry {
            var c: tSysCfg;
            c = baseCfg();
            c.faults = (lostReply=true, plainFail=false, lateLanding=true, maxFaults=2);
            c.dedupOnRetry = true;
            c.consumerDedup = true;
            c.ackDeadline = 1;
            c.skipMissing = true;
            c.producerCrash = true;
            c.consumerCrash = true;
            c.gcOn = true;
            c.gate = false;
            c.dequeueEvery = 1;
            new Driver(c);
        }
    }
}
module BufferImpl = { Driver, Producer, Consumer, GarbageCollector, Log, Clock };
module Env = { ObjectStore };

test tcNoFaults [main=TcNoFaults]:
    assert NoAckedLoss, NoDuplicateEntry, FencedConsumer, GCSafe
    in (union BufferImpl, Env, { TcNoFaults });
test tcLostReplySdkRetry [main=TcLostReplySdkRetry]:
    assert NoAckedLoss, NoDuplicateEntry, FencedConsumer, GCSafe
    in (union BufferImpl, Env, { TcLostReplySdkRetry });
test tcPlainFailures [main=TcPlainFailures]:
    assert NoAckedLoss, NoDuplicateEntry, FencedConsumer, GCSafe
    in (union BufferImpl, Env, { TcPlainFailures });
test tcLateLanding [main=TcLateLanding]:
    assert NoAckedLoss, NoDuplicateEntry, FencedConsumer, GCSafe
    in (union BufferImpl, Env, { TcLateLanding });
test tcProducerCrash [main=TcProducerCrash]:
    assert NoAckedLoss, NoDuplicateEntry, FencedConsumer, GCSafe
    in (union BufferImpl, Env, { TcProducerCrash });
test tcConsumerTakeover [main=TcConsumerTakeover]:
    assert NoAckedLoss, NoDuplicateEntry, FencedConsumer, GCSafe
    in (union BufferImpl, Env, { TcConsumerTakeover });
// Named tcGcGated (not tcGC) to avoid prefix-colliding with tcGCStall under `p check -tc`.
test tcGcGated [main=TcGC]:
    assert NoAckedLoss, NoDuplicateEntry, FencedConsumer, GCSafe
    in (union BufferImpl, Env, { TcGC });
test tcGCStall [main=TcGCStall]:
    assert NoAckedLoss, NoDuplicateEntry, FencedConsumer, GCSafe
    in (union BufferImpl, Env, { TcGCStall });
test tcFixA_LostReply [main=TcFixALostReply]:
    assert NoAckedLoss, NoDuplicateEntry, FencedConsumer, GCSafe, NoDuplicateDelivery
    in (union BufferImpl, Env, { TcFixALostReply });
test tcFixA_LateLanding [main=TcFixALateLanding]:
    assert NoAckedLoss, NoDuplicateEntry, FencedConsumer, GCSafe, NoDuplicateDelivery
    in (union BufferImpl, Env, { TcFixALateLanding });
test tcFixAB_LostReply [main=TcFixABLostReply]:
    assert NoAckedLoss, NoDuplicateDelivery, FencedConsumer, GCSafe
    in (union BufferImpl, Env, { TcFixABLostReply });
test tcFixAB_LateLanding [main=TcFixABLateLanding]:
    assert NoAckedLoss, NoDuplicateDelivery, FencedConsumer, GCSafe
    in (union BufferImpl, Env, { TcFixABLateLanding });
test tcFixAB_Takeover [main=TcFixABTakeover]:
    assert NoAckedLoss, NoDuplicateDelivery, FencedConsumer, GCSafe
    in (union BufferImpl, Env, { TcFixABTakeover });
test tcFixG_Stall [main=TcFixGStall]:
    assert NoAckedLoss, NoDuplicateEntry, FencedConsumer
    in (union BufferImpl, Env, { TcFixGStall });
test tcFixG_Dangling [main=TcFixGStall]:
    assert GCSafe
    in (union BufferImpl, Env, { TcFixGStall });
test tcFixGM_Stall [main=TcFixGMStall]:
    assert NoAckedLoss, NoDuplicateEntry, FencedConsumer
    in (union BufferImpl, Env, { TcFixGMStall });
test tcFixAll [main=TcFixAll]:
    assert NoAckedLoss, NoDuplicateDelivery, FencedConsumer
    in (union BufferImpl, Env, { TcFixAll });
