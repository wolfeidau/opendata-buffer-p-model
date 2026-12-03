# P model of the opendata buffer protocol

A [P](https://github.com/p-org/P) model of the stateless write-ahead buffer in
[opendata](https://github.com/databricks/opendata) (RFC 0001) and its Go producer in
[opendata-go](https://github.com/databricks/opendata-go). The checker finds a duplicate-delivery bug and a
garbage-collection race, and shows which fixes remove them.

- Producer: opendata-go `buffer/` at `04f46c2` (`enqueueBatch`, `casWithRetry`, `putWithRetry`), plus the
  AWS SDK's default retry of a failed request.
- Consumer and GC: Rust `buffer/src` (`consumer.rs`, `queue.rs`, `gc.rs`) at opendata `5f5c288`.
- Downstream: an abstract log that stores (data, sequence) atomically, as the RFC requires of the consumer's caller.

## The protocol in one paragraph

Producers upload a batch object, then append an entry pointing at it to a per-queue manifest using a
compare-and-swap: GET the manifest, append, PUT with `If-Match: <etag>`. On 412 they re-read and try again.
A consumer bumps an epoch in the manifest to fence older consumers, reads entries, writes them downstream and
dequeues them. GC deletes batch objects that no entry references and that are older than a grace period.

## The bug

If the reply to the manifest PUT is lost, the SDK resends the same request with the old ETag. The first PUT
already changed the object, so the resend gets 412. The producer treats that 412 as an ordinary conflict,
re-reads a manifest that already holds its entry, and appends it again. The batch is now listed twice and
delivered twice. A PUT that lands on the server after the client gave up (late landing) does the same.

The checker finds this in under 50 schedules (`tcLostReplySdkRetry`).

## What the checker showed

1. **A producer-side fix alone is not enough.** Fix A makes the producer skip the append if its entry is
   already in the manifest. But the consumer can read, deliver and dequeue the first copy before the producer
   re-reads, so the producer no longer sees it and appends again. The checker found this race after about
   5,200 schedules (`tcFixA_LateLanding`).
2. **The real guarantee is "no batch delivered twice"** (`NoDuplicateDelivery`), not "no entry listed twice".
   With the consumer also refusing a batch location it has already written (fix B), the manifest may briefly
   hold a duplicate entry, but the log never does.
3. **GC can delete an acknowledged batch.** Nothing bounds the time between a producer uploading a batch and
   its entry landing in the manifest. If that exceeds the grace period, GC deletes a batch that is about to be
   referenced (`tcGCStall`). An ack deadline below the grace period (fix G) means such a batch is never
   acknowledged, so no acknowledged data is lost. The checker then found a liveness bug: the consumer wedges on
   the dangling entry (`tcFixG_Stall`). Skipping a missing batch (fix GM) is safe because, with G, that batch
   was never acknowledged.

| Fix | Where | What |
|---|---|---|
| A `dedupOnRetry` | Producer | After every manifest re-read, skip the append if an entry with our batch location exists. |
| B `consumerDedup` | Consumer / log | Remember delivered locations; a known location is dequeued but not written again. |
| G `ackDeadline` | Producer | After the CAS succeeds, do not ack if the batch is older than the deadline (deadline < grace). The client retries. |
| GM `skipMissing` | Consumer | An entry whose batch object is missing is skipped instead of retried forever. |

All four are off by default, so the original test cases model the protocol as it is today.

## Results

Random strategy, 10,000 schedules unless noted. 2 producers × 3 batches, 1–2 consumers, 1–2 faults.

| Test | Fixes | Faults | Result |
|---|---|---|---|
| tcNoFaults | none | none | 0 bugs |
| tcLostReplySdkRetry | none | lost reply | **NoDuplicateEntry** violated |
| tcLateLanding | none | late landing | **NoDuplicateEntry** violated |
| tcPlainFailures, tcProducerCrash, tcConsumerTakeover, tcGcGated | none | each alone | 0 bugs |
| tcGCStall | none | upload-to-append window > grace | **GCSafe** violated: GC deletes a referenced batch |
| tcFixA_LostReply | A | lost reply | 0 bugs (the race exists but was not hit) |
| tcFixA_LateLanding | A | late landing | **NoDuplicateEntry** violated (dequeue race) |
| tcFixAB_LostReply, tcFixAB_LateLanding, tcFixAB_Takeover | A+B | each, plus consumer crash | 0 bugs |
| tcFixG_Stall | G | stall, GC | no acked loss; liveness violated (consumer wedges) |
| tcFixG_Dangling | G | stall, GC | **GCSafe** violated, by design |
| tcFixGM_Stall | G+GM | stall, GC | 0 bugs |
| tcFixAll | A+B+G+GM | lost reply, late landing, both crashes, GC, 2 faults | 0 bugs (random, `--sch-pos`, `--sch-pct 3`) |

The buggy configurations are kept as tests. If a change to the model makes them pass, the model has stopped
seeing the bug.

## Run it

Requires Docker. The toolchain is built from source at P commit `05038c8` (p-3.1.0-14).

```sh
docker build -t p-toolchain:3.1.0-14-g05038c8 toolchain   # or: mise run image
./check.sh tcLostReplySdkRetry 1000                        # or: mise run check tcLostReplySdkRetry 1000
./check.sh tcFixAll 10000
./check.sh tcFixAll 1000 --sch-pct 3                       # extra args go to `p check`
```

Some bugs are rare: `tcFixA_LateLanding` needs around 10,000 schedules to hit the dequeue race.
A failing run writes its trace to `Buffer/PCheckerOutput/BugFinding/`. `p check -tc` matches test names by
prefix, so no test name is a prefix of another.

## Layout

- `ObjectStore/` object store with Get, Put, PutIfMatch, List and Delete, and fault injection: lost reply
  (applied, caller sees an error), SDK resend, late landing, plain failure.
- `Buffer/PSrc` Producer, Consumer, GarbageCollector, Log (downstream), Clock, Client (SDK retry), Types.
- `Buffer/PSpec` NoAckedLoss, NoDuplicateEntry, NoDuplicateDelivery, FencedConsumer, GCSafe.
- `Buffer/PTst` Driver (harness) and Testscript (test cases and the `tSysCfg` flags).
- `toolchain/` Dockerfile for the P compiler and checker.

## Limits

- The bounds are small (`baseCfg` in `Buffer/PTst/Testscript.p`). The checker samples schedules; it does not
  prove the protocol for all sizes.
- One batch per CAS, sequential per producer. Get, List and Delete never fail. No backoff. Crashes happen only
  at step boundaries. Consumer-side storage errors are retried.
- Time is one logical clock shared by producers and GC. In a real system G needs deadline + clock skew < grace.
- The model's dedup window for B is unbounded. A real window must cover the longest time a producer can
  re-append one location.
- The Rust producer in opendata (`producer.rs`, `queue.rs`) has the same re-append loop and is not modelled.

## How it was built

The model was written with an AI coding assistant (Claude) working from the Go and Rust source and RFC 0001,
with the P compiler and checker as the feedback loop. Things that worked:

- **Start from a known bug.** Duplicate entries had already been seen in a fault-injection test. The first
  goal was a model that reproduces them; if the checker could not find the bug, the model was wrong.
- **Cite the code.** Each machine names the function or RFC section it models, so a reviewer can check the
  model against the source.
- **Fixes behind flags, buggy configs kept as tests.** Every fix is a `tSysCfg` flag, off by default. The
  checker proved fix A insufficient, which was not obvious from reading the code.
- **Adapt existing models.** The object store started from OSWALD's.

## Credits and licence

MIT, see `LICENSE`. The object store (`ObjectStore/PSrc/ObjectStore.p`) is adapted from
[nvartolomei/oswald](https://github.com/nvartolomei/oswald) `p/` at `fb1d190`, MIT, see
`licenses/OSWALD-LICENSE`. opendata and opendata-go are MIT; no code from them is included here.
