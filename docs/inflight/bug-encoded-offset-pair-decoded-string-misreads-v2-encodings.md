# `EncodedOffsetPair.getDecodedString()` reads three v2 encodings with the wrong decoder

<!-- inflight-type: bug -->
<!-- inflight-impact: blind-spot -->

**Unverified, and confined to a method only a test calls.** Seen while reading `EncodedOffsetPair`
for a point the author of astubbs#539 raised in a follow-up comment on that issue.

**The claim.** `getDecodedString()`'s arms for `BitSetV2Compressed`, `RunLengthV2` and
`RunLengthV2Compressed` all call `deserialiseBitSetWrap(data, v2)`: no decompression for the
compressed one, and a bitset decoder for the two run-length ones. `decodeBody`, the path production
uses, treats each of those three differently. Read side by side, the `getDecodedString()` arms look
like a copy-paste of the `BitSetV2` arm.

**What is established.** Nothing in any main tree calls `getDecodedString()`. Its one caller is a
test, `WorkManagerOffsetMapCodecManagerTest`. So if the claim holds, the finding is "a test helper
that prints the wrong thing for three encodings", not a product bug - and nobody has checked
whether that test ever hands it one of those three.

**To do.** Decode one instance of each of the three encodings through `getDecodedString()` and see
whether it fails or prints garbage. Then either give those arms the decoders `decodeBody` uses, with
a test per encoding, or remove `getDecodedString()` if its one test can assert on `decodeBody`'s
result instead.
