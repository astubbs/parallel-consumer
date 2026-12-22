package bz.stub.parallelconsumer.internal;

/*-
 * Copyright (C) 2020-2021 Confluent, Inc.
 * Modifications Copyright (C) 2026 Antony Stubbs and contributors
 */

public interface OffsetCommitter {
    void retrieveOffsetsAndCommit();
}
