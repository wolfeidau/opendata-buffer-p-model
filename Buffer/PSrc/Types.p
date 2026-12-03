// Shared types for the buffer model.
//
// Models: buffer RFC 0001 "Manifest Format" (entries + footer {entry_count,
// next_sequence, epoch}); opendata buffer/src/queue.rs Manifest (lines ~75-310).
// Simplifications: entry metadata dropped; entry_count is implicit
// (sizeof(entries)); batch objects carry only their own location.
//
// Locations are unique ints encoding a ULID-like timestamp:
//   loc = ts * 1000 + producerId * 100 + batchIndex   (ts = logical clock)
// The manifest lives at key -1; batch objects at keys >= 0.

type tEntry = (sn: int, loc: int);
type tManifest = (entries: seq[tEntry], nextSeq: int, epoch: int);
type tBatch = (loc: int);

fun manifestKey(): int { return -1; }
fun mkLoc(ts: int, pid: int, i: int): int { return ts * 1000 + pid * 100 + i; }
fun locTs(loc: int): int { return loc / 1000; }

// Writer kinds carried in tTag (instrumentation for specs).
fun kProducer(): int { return 1; }
fun kConsumerInit(): int { return 2; }
fun kConsumerDequeue(): int { return 3; }

fun noTag(): tTag { return (kind=0, epoch=0); }

// Events shared between machines and specs.
event eAcked: int;                       // producer watcher resolved OK for loc
event eLogged: (epoch: int, loc: int, sn: int);   // downstream log applied (data, sequence)
event eLogOpened: int;                   // log writer fenced up to epoch
event eFetchMissing: int;                // consumer found referenced batch missing
