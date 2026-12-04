# opendata-buffer-p-model

A state-machine model of the stateless write-ahead buffer in [opendata](https://github.com/databricks/opendata) ([RFC 0001](https://github.com/databricks/opendata/blob/5f5c288/buffer/rfcs/0001-stateless-buffer.md)) and its Go producer in [opendata-go](https://github.com/databricks/opendata-go), written in [P](https://github.com/p-org/P) (a formal methods language and model checker for distributed systems). The checker explores thousands of message interleavings and network fault timings (schedules) against safety and liveness specifications. It reproduces a duplicate-delivery bug and a garbage-collection race, and tests candidate fixes against both.

## Protocol Overview

![Protocol overview](docs/protocol.svg)

Producers upload a batch object, then append an entry pointing at it to a per-queue manifest using a compare-and-swap: GET the manifest, append, and PUT with `If-Match: <etag>`. On HTTP 412, producers re-read and retry. A consumer bumps an epoch in the manifest to fence older consumers, reads entries, writes them downstream, and dequeues them. GC deletes batch objects that no entry references and that are older than a grace period.

Modeled components:

- Producer: opendata-go [`buffer/`](https://github.com/databricks/opendata-go/tree/04f46c2/buffer) (`enqueueBatch`, `casWithRetry`, `putWithRetry`), plus the AWS SDK's default retry of a failed request.
- Consumer and GC: Rust [`buffer/src/`](https://github.com/databricks/opendata/tree/5f5c288/buffer/src) (`consumer.rs`, `queue.rs`, `gc.rs`) in opendata.
- Downstream: an abstract log that stores `(data, sequence)` atomically, as the RFC requires of the consumer's caller.

## Findings

### Duplicate Delivery

If the reply to the manifest PUT is lost, the SDK resends the same request with the old ETag. The first PUT already updated the object, so the resend gets HTTP 412. The producer treats that 412 as an ordinary conflict, re-reads a manifest that already holds its entry, and appends it again. The batch is now listed twice and delivered twice. A PUT that times out on the client but still lands on the server later (late landing) triggers the same path.

The checker finds this in under 50 schedules (`tcLostReplySdkRetry`).

A producer-side fix alone is not enough. Fix A makes the producer skip the append if its entry is already in the manifest, but the consumer can read, deliver, and dequeue the first copy before the producer re-reads. The producer then no longer sees its entry and appends again. The checker found this dequeue race after about 5,200 schedules (`tcFixA_LateLanding`).

The guarantee that holds end to end is "no batch delivered twice" (`NoDuplicateDelivery`), not "no entry listed twice". With the consumer also refusing a batch location it has already written (Fix B), the manifest may briefly hold a duplicate entry, but the log never does.

### Garbage-Collection Race

Nothing bounds the time between a producer uploading a batch and its entry landing in the manifest. If that window exceeds the grace period, GC deletes a batch that is about to be referenced in the manifest (`tcGCStall`).

Adding an ack deadline below the grace period (Fix G) ensures such a batch is never acknowledged, so no acknowledged data is lost. However, the checker then found a liveness bug: the consumer wedges retrying the dangling manifest entry (`tcFixG_Stall`). Skipping an entry whose batch object is missing (Fix GM) resolves the stall safely because, with Fix G, that batch was never acknowledged.

## Fixes

Fixes A and B address duplicate delivery; Fixes G and GM address the GC race. All four are behind `tSysCfg` flags and off by default, so the baseline test cases model the protocol as it is today.

| Fix | Where | What |
| --- | --- | --- |
| Fix A (`dedupOnRetry`) | Producer | After every manifest re-read, skip the append if an entry with our batch location exists. |
| Fix B (`consumerDedup`) | Consumer / log | Remember delivered locations; a known location is dequeued but not written again. |
| Fix G (`ackDeadline`) | Producer | After the CAS succeeds, do not ack if the batch is older than the deadline (`deadline < grace`). The caller retries. |
| Fix GM (`skipMissing`) | Consumer | An entry whose batch object is missing is skipped instead of retried forever. |

## Results

Random strategy, 10,000 schedules per passing test (failing tests stop on the first bug). Bounds: 2 producers × 3 batches, 1-2 consumers, 1-2 faults.

| Test | Fixes | Faults | Result |
| --- | --- | --- | --- |
| `tcNoFaults` | none | none | 0 bugs |
| `tcLostReplySdkRetry` | none | lost reply | `NoDuplicateEntry` violated (< 50 schedules) |
| `tcLateLanding` | none | late landing | `NoDuplicateEntry` violated |
| `tcPlainFailures`, `tcProducerCrash`, `tcConsumerTakeover` | none | each alone | 0 bugs |
| `tcGcGated` | none | GC (grace gate on), producer crash | 0 bugs |
| `tcGCStall` | none | upload-to-append window > grace | `GCSafe` violated: GC deletes a referenced batch |
| `tcFixA_LostReply` | A | lost reply | 0 bugs (race exists but was not hit in 10,000 schedules) |
| `tcFixA_LateLanding` | A | late landing | `NoDuplicateEntry` violated (~5,200 schedules, dequeue race) |
| `tcFixAB_LostReply`, `tcFixAB_LateLanding` | A+B | lost reply, late landing (each alone) | 0 bugs |
| `tcFixAB_Takeover` | A+B | lost reply, consumer crash (2 consumers) | 0 bugs |
| `tcFixG_Stall` | G | stall, GC | no acked loss; liveness violated (consumer wedges) |
| `tcFixG_Dangling` | G | stall, GC | `GCSafe` violated, by design |
| `tcFixGM_Stall` | G+GM | stall, GC | 0 bugs |
| `tcFixAll` | A+B+G+GM | lost reply, late landing, both crashes, GC (ungated), 2 faults | 0 bugs (random, `--sch-pos`, `--sch-pct 3`) |

Under Fix G, GC may still delete an unacknowledged batch whose upload-to-append window exceeded the grace period, leaving a dangling entry. `tcFixG_Dangling` checks `GCSafe` specifically to confirm that behavior still occurs, while `tcFixGM_Stall` and `tcFixAll` verify `NoAckedLoss` instead.

The buggy configurations are kept as tests. If a change to the model makes them pass, the model has stopped seeing the bug.

## Usage

Requires Docker (and optionally [mise](https://mise.jdx.dev/)). The toolchain image is built from source at [P `p-3.1.0-14`](https://github.com/p-org/P/commit/05038c8) (see [`toolchain/Dockerfile`](toolchain/Dockerfile)).

Build the P toolchain image:

```sh
docker build -t p-toolchain:3.1.0-14-g05038c8 toolchain
```

Or with `mise`:

```sh
mise run image
```

Compile the model and run a test case (`./check.sh` compiles and checks inside the container):

```sh
./check.sh tcLostReplySdkRetry 1000
```

Or with `mise`:

```sh
mise run check tcLostReplySdkRetry 1000
```

Run the full combined test suite or pass extra arguments through to `p check`:

```sh
./check.sh tcFixAll 10000
./check.sh tcFixAll 1000 --sch-pct 3
```

Some bugs are rare: `tcFixA_LateLanding` needs around 10,000 schedules to hit the dequeue race. A failing run writes its trace to `Buffer/PCheckerOutput/BugFinding/`.

## Layout

| Path | Contents |
| --- | --- |
| [`ObjectStore/`](ObjectStore/) | Object store (`Get`, `Put`, `PutIfMatch`, `List`, `Delete`) with lost-reply, late-landing, and plain-failure injection. |
| [`Buffer/PSrc/`](Buffer/PSrc/) | Machines and helpers: `Producer`, `Consumer`, `GarbageCollector`, `Log`, `Clock`, `Client` (SDK retry), `Types`. |
| [`Buffer/PSpec/`](Buffer/PSpec/) | Safety and liveness specs: `NoAckedLoss`, `NoDuplicateEntry`, `NoDuplicateDelivery`, `FencedConsumer`, `GCSafe`. |
| [`Buffer/PTst/`](Buffer/PTst/) | `Driver` harness and `Testscript` (test cases and `tSysCfg` flags). |
| [`toolchain/`](toolchain/) | Dockerfile for the pinned P compiler and checker. |

To browse the model without knowing P, start with [`Buffer/PSpec/`](Buffer/PSpec/) for the invariants being checked, then read [`Buffer/PSrc/Producer.p`](Buffer/PSrc/Producer.p) and [`Buffer/PSrc/Consumer.p`](Buffer/PSrc/Consumer.p) for the protocol and fix flags, and [`Buffer/PTst/Testscript.p`](Buffer/PTst/Testscript.p) for how each fault scenario is configured.

## Limitations

- The bounds are small (`baseCfg` in [`Buffer/PTst/Testscript.p`](Buffer/PTst/Testscript.p)). The checker samples schedules; it does not prove the protocol for all sizes.
- Concurrency and crashes are simplified: one batch per CAS, sequential per producer, no backoff, and crashes happen only at step boundaries.
- Storage faults are narrow: `Get`, `List`, and `Delete` never fail, and consumer-side storage errors are retried.
- Time is one logical clock shared by producers and GC. In a real system, Fix G (`ackDeadline`) needs `deadline + clock skew < grace`.
- The model's dedup window for Fix B (`consumerDedup`) is unbounded. A real window must cover the longest time a producer can re-append one location.
- The Rust producer in opendata (`producer.rs`, `queue.rs`) has the same re-append loop and is not modeled.

## Development Notes

The model was written with an AI coding assistant working from the Go and Rust source and RFC 0001, using the P compiler and checker as the feedback loop. Practices that worked:

- Start from a known bug: duplicate entries had already been seen in a fault-injection test. The first goal was a model that reproduces them; if the checker could not find the bug, the model was wrong.
- Cite the code: each machine names the function or RFC section it models, so a reviewer can check the model against the source.
- Keep fixes behind flags and keep failing baselines: putting each fix behind a `tSysCfg` flag let the checker disprove Fix A in isolation, which was not obvious from reading the code.
- Adapt existing models: the object store started from [nvartolomei/oswald](https://github.com/nvartolomei/oswald)'s P model.

## Credits

- [`ObjectStore/PSrc/ObjectStore.p`](ObjectStore/PSrc/ObjectStore.p) is adapted from [nvartolomei/oswald](https://github.com/nvartolomei/oswald/tree/fb1d190/p) under the [MIT license](licenses/OSWALD-LICENSE).
- [opendata](https://github.com/databricks/opendata) and [opendata-go](https://github.com/databricks/opendata-go) are MIT licensed; no code from them is included here.

## License

This project is released under the [MIT license](LICENSE) and is copyright [Mark Wolfe](https://www.wolfe.id.au).
