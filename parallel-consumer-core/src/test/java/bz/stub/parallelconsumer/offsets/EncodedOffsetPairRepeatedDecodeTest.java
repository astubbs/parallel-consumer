package bz.stub.parallelconsumer.offsets;

/*-
 * Copyright (C) 2026 Antony Stubbs and contributors
 */

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * An {@link EncodedOffsetPair} can be decoded more than once and gives the same answer each time.
 * <p>
 * The compressed encodings read their payload through a stream that advances the buffer it is given. Handed the
 * instance's own buffer, the first decode left it exhausted and a second decode of the same instance saw nothing.
 * Nothing in production decodes one instance twice, so this was a trap for the next caller, not a live defect - see
 * astubbs/parallel-consumer#539, where the reporter pointed it out.
 */
@ResourceLock(value = OffsetSimultaneousEncoder.COMPRESSION_FORCED_RESOURCE_LOCK)
class EncodedOffsetPairRepeatedDecodeTest {

    @Test
    void everyEncodingDecodesTheSameTwice() {
        long base = 0;
        long highestSucceeded = 300;
        Set<Long> incompletes = new TreeSet<>(Arrays.asList(1L, 4L, 5L, 100L, 211L, 299L));

        boolean previous = OffsetSimultaneousEncoder.compressionForced;
        OffsetSimultaneousEncoder.compressionForced = true;
        Map<OffsetEncoding, byte[]> encodings;
        OffsetSimultaneousEncoder encoder = new OffsetSimultaneousEncoder(base, highestSucceeded, new TreeSet<>(incompletes));
        try {
            encodings = encoder.invoke().getEncodingMap();
        } finally {
            OffsetSimultaneousEncoder.compressionForced = previous;
        }

        Set<OffsetEncoding> covered = EnumSet.noneOf(OffsetEncoding.class);
        for (Map.Entry<OffsetEncoding, byte[]> entry : encodings.entrySet()) {
            OffsetEncoding encoding = entry.getKey();
            byte[] packed = encoder.packEncoding(new EncodedOffsetPair(encoding, ByteBuffer.wrap(entry.getValue())));
            EncodedOffsetPair pair = EncodedOffsetPair.unwrap(packed);

            Set<Long> first = pair.getDecodedIncompletes(base).getIncompleteOffsets();
            Set<Long> second = pair.getDecodedIncompletes(base).getIncompleteOffsets();

            assertThat(first).as("first decode of %s", encoding).containsExactlyInAnyOrderElementsOf(incompletes);
            assertThat(second).as("second decode of %s", encoding).containsExactlyInAnyOrderElementsOf(incompletes);
            covered.add(encoding);
        }

        // without the compressed arms this would pass over an untouched bug: they are the ones that consumed the buffer
        assertThat(covered).contains(
                OffsetEncoding.BitSetV2Compressed,
                OffsetEncoding.RunLengthV2Compressed,
                OffsetEncoding.BitSetV2,
                OffsetEncoding.RunLengthV2);
    }
}
