package bz.stub.parallelconsumer.offsets;

/*-
 * Copyright (C) 2020-2021 Confluent, Inc.
 * Modifications Copyright (C) 2026 Antony Stubbs and contributors
 */
public class RunlengthV1EncodingNotSupported extends EncodingNotSupportedException {
    public RunlengthV1EncodingNotSupported(final String msg) {
        super(msg);
    }
}
