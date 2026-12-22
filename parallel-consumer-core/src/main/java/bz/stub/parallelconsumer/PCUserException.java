package bz.stub.parallelconsumer;

/*-
 * Copyright (C) 2020-2022 Confluent, Inc.
 * Modifications Copyright (C) 2026 Antony Stubbs and contributors
 */

/**
 * todo
 */
public class PCUserException extends RuntimeException {
    public PCUserException(String message) {
        super(message);
    }

    public PCUserException(String message, Throwable cause) {
        super(message, cause);
    }

    public PCUserException(Throwable cause) {
        super(cause);
    }
}
