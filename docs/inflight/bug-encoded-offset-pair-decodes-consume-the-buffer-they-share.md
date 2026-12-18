# Two decodes of one `EncodedOffsetPair` share a buffer, and each one consumes it

<!-- inflight-type: bug -->
<!-- inflight-impact: blind-spot -->

**Not investigated - this note exists so it is.** Reported by the author of astubbs#539 in a
follow-up comment on that issue, as an aside to the Kafka 4.4 report, and deliberately left out of
that fix: it is existing behaviour, not something the fix introduced.

**The claim.** `EncodedOffsetPair.getDecodedString()` and `EncodedOffsetPair#decodeBody` both hand the
instance's one `data` buffer to `OffsetSimpleSerialisation.decompressZstd`. The stream that wraps
it reads the buffer in place and advances its position - Kafka's class did, and the replacement in
`internal.utils.ByteBufferInputStream` does so on purpose, to stay zero-copy. So if both ran on one
instance, the second would be given an exhausted buffer and decode nothing, or fail.

**What is established, by reading only:**

- Both methods decompress `data` directly, with no `duplicate()` or `slice()` first.
- In the main tree nothing calls `getDecodedString()`. Its only caller is a test,
  `WorkManagerOffsetMapCodecManagerTest`. `decodeBody` is the production path.

**What is not established:**

- whether any test calls both on one instance, and so is asserting on an already-consumed buffer;
- whether the uncompressed arms have the same property - they pass `data` to the deserialisers
  without a copy too;
- whether `decodeBody` can run twice on one instance in production, for example when a decode is
  retried or logged after a failure.

**A second thing seen while reading, equally unverified.** `getDecodedString()`'s arms for
`BitSetV2Compressed`, `RunLengthV2` and `RunLengthV2Compressed` all call
`deserialiseBitSetWrap(data, v2)`: no decompression for the compressed ones, and a bitset decoder
for the run-length ones. `decodeBody` treats each of those differently. If that is a real defect it
is confined to a method only a test calls, which would make the finding "a test helper that prints
the wrong thing", not a product bug - but nobody has checked.

**To do.** Write a test that decodes one instance twice, for each encoding. If the second decode
differs, either make each decode read a `duplicate()` of the buffer, or remove `getDecodedString()`
if the test that uses it can assert on `decodeBody`'s result instead.

The reply owed to the reporter says this point is open.
