package bz.stub.parallelconsumer.offsets;

/*-
 * Copyright (C) 2020-2022 Confluent, Inc.
 * Modifications Copyright (C) 2026 Antony Stubbs and contributors
 */

import bz.stub.parallelconsumer.internal.ParallelConsumerInternalException;

public class NoEncodingPossibleException extends ParallelConsumerInternalException {

    public NoEncodingPossibleException(String msg) {
        super(msg);
    }
}
