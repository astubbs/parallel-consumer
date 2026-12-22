package bz.stub.parallelconsumer.internal;

/*-
 * Copyright (C) 2020-2022 Confluent, Inc.
 * Modifications Copyright (C) 2026 Antony Stubbs and contributors
 */

/**
 * Generic Parallel Consumer parent exception.
 */
public class ParallelConsumerInternalException extends Exception {
    public ParallelConsumerInternalException(String msg) {
        super(msg);
    }
}
