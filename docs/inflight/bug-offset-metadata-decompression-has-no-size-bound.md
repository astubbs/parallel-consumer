# Offset metadata is decompressed whole, with no bound on what it expands to

<!-- inflight-type: bug -->
<!-- inflight-impact: crash -->

**Found by reading, not reproduced, and not designed - this note exists so it is picked up.**
`OffsetSimpleSerialisation.decompressZstd`, `decompressSnappy` and `decompressGzip` each wrap the
committed payload in a decompressing stream and call `readFully` on it. Nothing limits how many
bytes come out, so a small payload that expands enormously is read into one array until the heap is
exhausted.

**It is the compressed twin of the run-length case, and has the same reach and the same loudness.**
[`bug-a-huge-incomplete-run-allocates-before-anything-can-check-it.md`](bug-a-huge-incomplete-run-allocates-before-anything-can-check-it.md)
records a run-length entry that asks for two billion boxed longs. This is the step before it: the
expansion happens in the decompressor, before any decoder sees a length to check. Like that one, it
is reachable by anything that can write offset metadata for the consumer group, it happens during
the rebalance callback, and it fails loudly with an `OutOfMemoryError` and not a silent skip. The
bad commit stays on the broker, so the consumer dies again on each restart until the offset is
reset.

**Why it came up.** CVE-2026-111551, against Kafka's own `ListDeserializer`, is "allocate from a
size read out of the input". Checking whether this library's decoders share that defect is what
turned this up - see `deps-cve-backlog.md`. The bitset decoder is guarded (astubbs#207); run-length
and decompression are not.

**Unlike the run-length case, a bound here can be derived.** That note's objection is that a
decode-side bound needs a number nobody can justify. Here there is one: the uncompressed encodings
this library writes are bounded by what it will put in commit metadata in the first place, so a
decompressed payload larger than the largest payload the encoders could have compressed is not one
this library wrote. Nobody has worked out that number or checked it against what the encoders
actually produce. Do that before choosing it - a wrong bound rejects real commits, which is the
worse failure.

**To do.** A test with a small payload that expands past any plausible offset map, for each of the
three codecs; then a bounded read that raises `CorruptOffsetMetadataException`, so the existing
invalid-metadata policy decides what happens instead of the heap.
