package bz.stub.parallelconsumer.internal.utils;

/*-
 * Copyright (C) 2020 Confluent, Inc.
 * Modifications Copyright (C) 2026 Antony Stubbs and contributors
 */

import org.slf4j.helpers.MessageFormatter;

public class StringUtils {

    public static String msg(String s, Object... args) {
        return MessageFormatter.arrayFormat(s, args).getMessage();
    }

    public static boolean isBlank(final String property) {
        if (property == null) return true;
        else return property.trim().isEmpty(); // isBlank @since 11
    }
}
