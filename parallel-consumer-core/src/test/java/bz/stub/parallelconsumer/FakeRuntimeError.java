package bz.stub.parallelconsumer;

/*-
 * Copyright (C) 2020-2022 Confluent, Inc.
 * Modifications Copyright (C) 2026 Antony Stubbs and contributors
 */

/**
 * Used for testing error handling - easier to identify than a plan exception.
 */
public class FakeRuntimeError extends PCRetriableException {
    public FakeRuntimeError(String msg) {
        super(msg);
    }
}
