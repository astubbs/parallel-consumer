package bz.stub.parallelconsumer.internal.utils;

/*-
 * Copyright (C) 2020-2022 Confluent, Inc.
 * Modifications Copyright (C) 2026 Antony Stubbs and contributors
 */

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;

/**
 * Simple identifier tuple for Topic Partitions
 */
public final class KafkaUtils {

    public static TopicPartition toTopicPartition(ConsumerRecord<?, ?> rec) {
        return new TopicPartition(rec.topic(), rec.partition());
    }

}
