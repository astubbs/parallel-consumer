
/*-
 * Copyright (C) 2020-2024 Confluent, Inc.
 * Modifications Copyright (C) 2026 Antony Stubbs and contributors
 */
package bz.stub.parallelconsumer.integrationTests.utils;

import bz.stub.parallelconsumer.ParallelConsumerOptions;
import bz.stub.parallelconsumer.ParallelConsumerOptions.CommitMode;
import bz.stub.parallelconsumer.ParallelConsumerOptions.ProcessingOrder;
import bz.stub.parallelconsumer.ParallelEoSStreamProcessor;
import bz.stub.parallelconsumer.internal.PCModuleTestEnv;
import bz.stub.parallelconsumer.state.ModelUtils;
import lombok.Getter;
import lombok.Setter;
import lombok.extern.slf4j.Slf4j;
import one.util.streamex.IntStreamEx;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.CreateTopicsResult;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.IsolationLevel;
import org.apache.kafka.common.TopicCollection;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.awaitility.Awaitility;
import org.awaitility.core.ConditionTimeoutException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.testcontainers.kafka.KafkaContainer;
import pl.tlinkowski.unij.api.UniLists;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.Properties;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.stream.Collectors;

import static bz.stub.parallelconsumer.ParallelConsumerOptions.CommitMode.PERIODIC_CONSUMER_ASYNCHRONOUS;
import static bz.stub.parallelconsumer.ParallelConsumerOptions.CommitMode.PERIODIC_TRANSACTIONAL_PRODUCER;
import static bz.stub.parallelconsumer.integrationTests.utils.KafkaClientUtils.ProducerMode.NOT_TRANSACTIONAL;
import static bz.stub.parallelconsumer.integrationTests.utils.KafkaClientUtils.ProducerMode.TRANSACTIONAL;
import static java.time.Duration.ofMillis;
import static java.time.Duration.ofSeconds;
import static java.util.Optional.empty;
import static org.apache.commons.lang3.RandomUtils.nextInt;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Utilities for creating and manipulating clients
 * <p>
 * Caution: When creating new consumers with new group ids, the old group id is overwritten and so cannot be
 * automatically be reused anymore.
 *
 * @author Antony Stubbs
 */
@Slf4j
public class KafkaClientUtils implements AutoCloseable {

    public static final int MAX_POLL_RECORDS = 10_000;
    public static final String GROUP_ID_PREFIX = "group-1-";

    /**
     * Gives every PC built here a unique id so its threads ({@code pc-control-PCn}, {@code pc-broker-poll-PCn})
     * and the {@code pcId} MDC are attributable to one instance in the logs. Without it, concurrent PC
     * instances all log under the same generic thread names and are impossible to tell apart - which made
     * the confluentinc#857 silent-stall investigation much harder than it needed to be.
     */
    private static final AtomicInteger PC_INSTANCE_COUNTER = new AtomicInteger();

    class PCVersion {
        public static final String V051 = "0.5.1";
    }


    private final KafkaContainer kContainer;

    @Getter
    private KafkaConsumer<String, String> consumer;

    @Setter
    private OffsetResetStrategy offsetResetPolicy = OffsetResetStrategy.EARLIEST;

    @Getter
    private KafkaProducer<String, String> producer;

    /**
     * volatile + nulled on {@link #close()}: the ambient probe's sampler daemon thread reads this via
     * {@link #adminIfOpen()} before each admin read, so it must see both the open() assignment and the
     * close() clear - otherwise a still-running sampler can call into a closed client.
     */
    @Getter
    private volatile AdminClient admin;

    /**
     * The admin client only while inside the {@link #open()}..{@link #close()} window, else empty.
     * The lifecycle-safe accessor for background samplers (the ambient probe): empty means "no usable
     * admin client right now - skip this sample". Mid-test code can keep using {@link #getAdmin()}.
     */
    public Optional<AdminClient> adminIfOpen() {
        return Optional.ofNullable(admin);
    }

    @Getter
    @Setter
    private volatile String groupId = GROUP_ID_PREFIX + nextInt();

    /**
     * todo docs
     */
    private KafkaConsumer<String, String> lastConsumerConstructed;

    public KafkaClientUtils(KafkaContainer kafkaContainer) {
        // No broker tuning here. BrokerIntegrationTest starts the singleton container in a static
        // initialiser, so any addEnv() at this point lands on an already-running broker and does
        // nothing - which is how the transaction.state.log settings that used to sit here went on
        // reading as load-bearing long after the container started defaulting them to 1 itself.
        // Broker config has exactly one owner: BrokerIntegrationTest#createKafkaContainer.
        kafkaContainer.start();
        this.kContainer = kafkaContainer;
    }

    private Properties setupCommonProps() {
        var commonProps = new Properties();
        String servers = this.kContainer.getBootstrapServers();
        commonProps.put("bootstrap.servers", servers);
        return commonProps;
    }

    private Properties setupProducerProps() {
        var producerProps = setupCommonProps();

        producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        return producerProps;
    }

    public Properties setupConsumerProps(String groupIdToUse) {
        var consumerProps = setupCommonProps();

        //
        consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, groupIdToUse);
        consumerProps.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        consumerProps.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, IsolationLevel.READ_COMMITTED.toString().toLowerCase(Locale.ROOT));

        // Reset
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, offsetResetPolicy.name().toLowerCase());

        //
        //    consumerProps.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, 10);
        //    consumerProps.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, 100);

        // make sure we can download lots of records if they're small. Default is 500
//        consumerProps.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 1_000_000);
        consumerProps.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, MAX_POLL_RECORDS);

        return consumerProps;
    }

    @BeforeEach
    public void open() {
        log.info("Setting up clients...");
        consumer = this.createNewConsumer();
        producer = this.createNewProducer(false);
        admin = AdminClient.create(setupCommonProps());
    }

    @AfterEach
    public void close() {
        if (producer != null)
            producer.close();
        if (consumer != null)
            consumer.close();
        if (admin != null) {
            try {
                admin.close();
            } finally {
                admin = null; // publish "closed" to sampler threads via adminIfOpen(), even if close() throws; open() reassigns per test
            }
        }
    }

    public enum GroupOption {
        REUSE_GROUP,
        NEW_GROUP
    }


    public <K, V> KafkaConsumer<K, V> createNewConsumer(String groupId) {
        return createNewConsumer(groupId, new Properties());
    }

    public <K, V> KafkaConsumer<K, V> createNewConsumer(GroupOption reuseGroup) {
        return createNewConsumer(reuseGroup.equals(GroupOption.NEW_GROUP));
    }

    public <K, V> KafkaConsumer<K, V> createNewConsumer() {
        return createNewConsumer(false);
    }

    @Deprecated
    public <K, V> KafkaConsumer<K, V> createNewConsumer(boolean newConsumerGroup) {
        return createNewConsumer(newConsumerGroup, new Properties());
    }

    @Deprecated
    public <K, V> KafkaConsumer<K, V> createNewConsumer(Properties options) {
        return createNewConsumer(false, options);
    }

    public <K, V> KafkaConsumer<K, V> createNewConsumer(boolean newConsumerGroup, Properties options) {
        if (newConsumerGroup) {
            // overwrite the group id with a new one
            String newGroupId = GROUP_ID_PREFIX + nextInt();
            this.groupId = newGroupId; // save it for reuse later
        }
        return createNewConsumer(this.groupId, options);
    }

    @Deprecated
    public <K, V> KafkaConsumer<K, V> createNewConsumer(String groupId, Properties options) {
        Properties properties = setupConsumerProps(groupId);

        // override with custom
        properties.putAll(options);

        KafkaConsumer<K, V> kvKafkaConsumer = new KafkaConsumer<>(properties);
        log.debug("New consume {}", kvKafkaConsumer);
        return kvKafkaConsumer;
    }

    /**
     * The transaction timeout every transactional producer built here gets unless a test asks for another one.
     * Short on purpose - a test that abandons a transaction should not wait out Kafka's 60s default before the
     * broker reaps it.
     */
    public static final Duration DEFAULT_TRANSACTION_TIMEOUT = ofSeconds(10);

    /**
     * Initialises the producer as well, so can't use with PC
     */
    public <K, V> KafkaProducer<K, V> createAndInitNewTransactionalProducer() {
        return createAndInitNewTransactionalProducer(DEFAULT_TRANSACTION_TIMEOUT);
    }

    /**
     * As {@link #createAndInitNewTransactionalProducer()}, but with a chosen {@code transaction.timeout.ms}.
     * <p>
     * Two things need this. A test that deliberately blows the transaction timeout needs a timeout short enough
     * to observe (the broker reaps a timed-out transaction on its own cleanup tick, so the wait is the timeout
     * plus up to one tick). And a scenario whose user function dwells longer than the default 10s while holding
     * the produce lock needs a timeout above that dwell, or every heavy record fences its own producer for
     * reasons that have nothing to do with what the test is measuring.
     *
     * @param transactionTimeout the value for {@code transaction.timeout.ms}
     */
    public <K, V> KafkaProducer<K, V> createAndInitNewTransactionalProducer(Duration transactionTimeout) {
        return createAndInitNewTransactionalProducer(transactionTimeout, empty());
    }

    /**
     * As {@link #createAndInitNewTransactionalProducer(Duration)}, but with a caller-chosen, stable
     * {@code transactional.id} instead of the random one.
     * <p>
     * A crash-and-replay test needs this: the replacement producer only <em>fences</em> the abandoned one when
     * both carry the same transactional id. With the default random id the abandoned transaction is nobody's
     * predecessor, so it pins the last stable offset until it times out, and an "is it visible?" assertion can
     * pass for entirely the wrong reason.
     *
     * @param stableTransactionalId the transactional id to reuse across instances, or empty for the default
     *                              random one
     */
    public <K, V> KafkaProducer<K, V> createAndInitNewTransactionalProducer(Duration transactionTimeout,
                                                                           Optional<String> stableTransactionalId) {
        KafkaProducer<K, V> txProd = createNewProducer(TRANSACTIONAL, transactionTimeout, stableTransactionalId);
        txProd.initTransactions();
        return txProd;
    }

    /**
     * @deprecated use the enum version {@link #createNewProducer(ProducerMode)} instead, since = {@link PCVersion#V051}
     */
    @Deprecated
    public <K, V> KafkaProducer<K, V> createNewProducer(boolean transactional) {
        var mode = transactional ? TRANSACTIONAL : NOT_TRANSACTIONAL;
        return createNewProducer(mode);
    }

    public KafkaProducer<String, String> createNewProducer(CommitMode commitMode) {
        return createNewProducer(ProducerMode.matching(commitMode));
    }

    /**
     * As {@link #createNewProducer(CommitMode)}, but lets the caller pin producer config this helper would otherwise
     * leave at the client default. A test whose behaviour depends on a specific value should pin it here rather than
     * inherit it, so the dependency lives in the test instead of in a comment.
     */
    public KafkaProducer<String, String> createNewProducer(CommitMode commitMode, Properties overrides) {
        return createNewProducer(ProducerMode.matching(commitMode), overrides);
    }

    public <K, V> KafkaProducer<K, V> createNewProducer(ProducerMode mode) {
        return createNewProducer(mode, new Properties());
    }

    public <K, V> KafkaProducer<K, V> createNewProducer(ProducerMode mode, Properties overrides) {
        return createNewProducer(mode, DEFAULT_TRANSACTION_TIMEOUT, empty(), overrides);
    }

    /**
     * @param transactionTimeout    {@code transaction.timeout.ms} for a {@link ProducerMode#TRANSACTIONAL}
     *                              producer - see {@link #createAndInitNewTransactionalProducer(Duration)} for
     *                              why a test would move it. Ignored for a non-transactional producer.
     * @param stableTransactionalId a fixed {@code transactional.id}, or empty for the default random one - see
     *                              {@link #createAndInitNewTransactionalProducer(Duration, Optional)}
     */
    public <K, V> KafkaProducer<K, V> createNewProducer(ProducerMode mode,
                                                        Duration transactionTimeout,
                                                        Optional<String> stableTransactionalId) {
        return createNewProducer(mode, transactionTimeout, stableTransactionalId, new Properties());
    }

    /**
     * The one builder the overloads above all reach: transaction settings the typed parameters name, then
     * {@code overrides} last so a caller can pin anything this helper set.
     */
    private <K, V> KafkaProducer<K, V> createNewProducer(ProducerMode mode,
                                                         Duration transactionTimeout,
                                                         Optional<String> stableTransactionalId,
                                                         Properties overrides) {
        Properties properties = setupProducerProps();

        var txProps = new Properties();
        txProps.putAll(properties);

        if (mode.equals(TRANSACTIONAL)) {
            // random number by default, so we get a unique producer tx session each time. Normally wouldn't do this in
            // production, but sometimes running in the test suite our producers' step on each other between test runs
            // and this causes Producer Fenced exceptions:
            // Error looks like: Producer attempted an operation with an old epoch. Either there is a newer producer with
            // the same transactionalId, or the producer's transaction has been expired by the broker.
            // A test that WANTS the fencing - one restarted instance taking over from an abandoned one - opts out by
            // passing a stable id.
            String transactionalId = stableTransactionalId
                    .orElseGet(() -> this.getClass().getSimpleName() + ":" + nextInt());
            txProps.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, transactionalId); // required for tx
            txProps.put(ProducerConfig.TRANSACTION_TIMEOUT_CONFIG, (int) transactionTimeout.toMillis());
        }

        // last, so a caller can pin anything this helper set above
        txProps.putAll(overrides);

        KafkaProducer<K, V> kvKafkaProducer = new KafkaProducer<>(txProps);

        log.debug("New producer {}", kvKafkaProducer);
        return kvKafkaProducer;
    }

    public enum ProducerMode {
        TRANSACTIONAL, NOT_TRANSACTIONAL;

        public static ProducerMode matching(CommitMode commitMode) {
            return commitMode.equals(PERIODIC_TRANSACTIONAL_PRODUCER)
                    ? TRANSACTIONAL
                    : NOT_TRANSACTIONAL;
        }
    }

    /**
     * Create a single named topic and block until the broker confirms it exists, tolerating a
     * topic that already exists (idempotent).
     * <p>
     * Prefer this over calling {@code getAdmin().createTopics(...)} directly: it waits for creation
     * to actually complete, avoiding the flaky "topic not ready yet" races a bare or short-timeout
     * call produces on a cold or loaded CI broker.
     */
    public CreateTopicsResult createTopic(String name, int numPartitions) {
        return createTopicsBlocking(UniLists.of(new NewTopic(name, numPartitions, (short) 1)));
    }

    public List<NewTopic> createTopics(int numTopics) {
        List<NewTopic> newTopics = IntStreamEx.range(numTopics)
                .mapToObj(i
                        -> new NewTopic("in-" + i + "-" + nextInt(), empty(), empty()))
                .toList();
        createTopicsBlocking(newTopics);
        return newTopics;
    }

    /**
     * Generous bound for topic creation. Far above the ~sub-second a healthy broker needs (the old
     * 1s bound here was the flake), but bounded so a genuinely unresponsive broker fails fast with a
     * clear message instead of hanging the test until the outer CI timeout.
     */
    private static final int TOPIC_CREATE_TIMEOUT_SECONDS = 60;

    /**
     * Bound on ONE admin round trip inside the readiness poll, deliberately much smaller than the overall
     * {@link #TOPIC_CREATE_TIMEOUT_SECONDS} budget the poll runs under. Sharing one constant between the two
     * means a single slow call can spend the entire budget without the loop ever polling again, and the
     * failure then reports as "partition leaders never elected" when what actually happened was one stalled
     * admin request.
     */
    private static final int ADMIN_CALL_TIMEOUT_SECONDS = 10;

    /**
     * Shared blocking topic create: submits the topics and waits for the broker to confirm creation.
     * Tolerates {@link TopicExistsException} so callers can "ensure" a topic idempotently; any other
     * failure propagates as a {@link RuntimeException} rather than being silently swallowed.
     */
    private CreateTopicsResult createTopicsBlocking(List<NewTopic> newTopics) {
        CreateTopicsResult result = getAdmin().createTopics(newTopics);
        try {
            result.all().get(TOPIC_CREATE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
        } catch (TimeoutException e) {
            throw new RuntimeException("Timed out after " + TOPIC_CREATE_TIMEOUT_SECONDS
                    + "s waiting for the broker to create topics " + newTopics, e);
        } catch (ExecutionException e) {
            if (!(e.getCause() instanceof TopicExistsException)) {
                throw new RuntimeException(e);
            }
            // topic already exists — idempotent create, fine
        }
        awaitPartitionLeaders(newTopics.stream().map(NewTopic::name).collect(Collectors.toList()));
        return result;
    }

    /**
     * Blocks until every partition of every named topic has an elected leader.
     * <p>
     * <b>Topic creation completing does not mean the topic is writable.</b> {@code createTopics(..).all()}
     * resolves when the controller has accepted the topic; electing a leader per partition, and making that
     * leadership known to the broker serving produce requests, happens afterwards. Produce into that window
     * and the broker answers {@code NOT_LEADER_OR_FOLLOWER} - which is retriable, so it looks harmless.
     * <p>
     * It is not harmless for an <b>idempotent</b> producer, which every test here uses by default. The
     * rejected in-flight batches come back out of order, the producer's sequence numbers desynchronise from
     * the broker's, and it spins on {@code OUT_OF_ORDER_SEQUENCE_NUMBER} until {@code delivery.timeout.ms}
     * expires - surfacing two minutes later as {@code TimeoutException: Expiring N record(s)}, with the real
     * cause scrolled far off the top of the log.
     * <p>
     * The window is wider under KRaft than it was under ZooKeeper, which is how this arrived with the move to
     * the {@code apache/kafka} image - but nothing about the race was ever ZooKeeper-specific, and closing it
     * here removes it for every broker. Fixed in the shared helper, not in the tests that happened to lose
     * the race, because any test creating a topic and producing to it can lose it.
     * <p>
     * Measurements, the control arm, and the traps this failure sets:
     * {@code docs/solutions/test-flakiness/topic-created-is-not-topic-writable-kraft-2026-08-12.md}.
     */
    private void awaitPartitionLeaders(List<String> topicNames) {
        try {
            Awaitility.await("partition leaders serving for " + topicNames)
                    .atMost(ofSeconds(TOPIC_CREATE_TIMEOUT_SECONDS))
                    .pollInterval(ofMillis(50))
                    .pollDelay(Duration.ZERO)
                    .until(() -> everyPartitionServesALeaderOnlyRequest(topicNames));
        } catch (ConditionTimeoutException e) {
            throw new RuntimeException("Timed out after " + TOPIC_CREATE_TIMEOUT_SECONDS
                    + "s waiting for every partition of " + topicNames + " to serve a leader-only request. "
                    + "The topics exist - the controller accepted them - but no leader is answering, so "
                    + "producing to them now would desynchronise an idempotent producer. Raise log level to "
                    + "debug on this class for the per-poll broker error.", e);
        }
    }

    /**
     * Asks each partition for its end offset - a request only its leader can answer - rather than asking the
     * cluster who the leader is.
     * <p>
     * <b>Metadata naming a leader is not the same as that leader serving.</b> The broker learns the assignment
     * from the metadata log and can report it through {@code describeTopics} before it has finished
     * transitioning the local replica into the leader role, so a describe-only check still leaves a window
     * open - measured, not assumed: it cut the trigger from 25 occurrences per suite run to 2, not to zero.
     * Serving a leader-only request is the property the producer actually needs, so that is what is asserted.
     */
    private boolean everyPartitionServesALeaderOnlyRequest(List<String> topicNames) {
        try {
            // Both round trips are inside the try on purpose. The serving broker can still answer the DESCRIBE
            // with UnknownTopicOrPartition in the same window this method exists to wait out - it learns the
            // assignment from the metadata log after the controller accepted the create - so a describe failure
            // is the "not ready yet" signal too, not a reason to give up. Awaitility does not ignore exceptions
            // from a polled condition by default, so anything escaping here kills the wait outright.
            var partitions = getAdmin()
                    .describeTopics(TopicCollection.ofTopicNames(topicNames))
                    .allTopicNames().get(ADMIN_CALL_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .values().stream()
                    .flatMap(topic -> topic.partitions().stream()
                            .map(partition -> new TopicPartition(topic.name(), partition.partition())))
                    .collect(Collectors.toMap(Function.identity(), tp -> OffsetSpec.latest()));

            getAdmin().listOffsets(partitions).all().get(ADMIN_CALL_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            return true;
        } catch (ExecutionException | TimeoutException notReadyYet) {
            log.debug("Partitions of {} not yet serving as leader, retrying", topicNames, notReadyYet);
            return false;
        } catch (InterruptedException e) {
            // Not a "not ready yet": the test is being torn down, so polling again is the wrong answer.
            // Restore the flag before abandoning the wait, matching createTopicsBlocking above.
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted waiting for partition leaders of " + topicNames, e);
        }
    }

    public List<String> produceMessages(String topicName, long numberToSend) throws InterruptedException, ExecutionException {
        return produceMessages(topicName, numberToSend, "", numberToSend);
    }

    public List<String> produceMessages(String topicName, long numberToSend, long numberOfUniqueKeys) throws InterruptedException, ExecutionException {
        return produceMessages(topicName, numberToSend, "", numberOfUniqueKeys);
    }

    public List<String> produceMessages(String topicName, long numberToSend, String prefix) throws InterruptedException, ExecutionException {
        return produceMessages(topicName, numberToSend, prefix, numberToSend);
    }

    public List<String> produceMessages(String topicName, long numberToSend, String prefix, long numberOfUniqueKeys) throws InterruptedException, ExecutionException {
        log.info("Producing {} messages to {}", numberToSend, topicName);
        final List<String> expectedKeys = new ArrayList<>();
        List<Future<RecordMetadata>> sends = new ArrayList<>();
        try (Producer<String, String> kafkaProducer = createNewProducer(false)) {

            var mu = new ModelUtils(new PCModuleTestEnv());
            List<ProducerRecord<String, String>> recs = new ArrayList<>();
            while (recs.size() < numberToSend) { //generate records in blocks of numberOfUniqueKeys
                recs.addAll(mu.createProducerRecords(topicName, numberOfUniqueKeys, prefix));
            }
            recs = recs.subList(0, (int) numberToSend); //trim back to requested number to send

            for (var record : recs) {
                Future<RecordMetadata> send = kafkaProducer.send(record, (meta, exception) -> {
                    if (exception != null) {
                        log.error("Error sending, ", exception);
                    }
                });
                sends.add(send);
                expectedKeys.add(record.key());
            }
            log.debug("Finished sending test data");
        }
        // make sure we finish sending before next stage
        log.debug("Waiting for broker acks");
        for (Future<RecordMetadata> send : sends) {
            RecordMetadata recordMetadata = send.get();
            boolean b = recordMetadata.hasOffset();
            assertThat(b).isTrue();
        }
        assertThat(sends).hasSize(Math.toIntExact(numberToSend));
        return expectedKeys;
    }

    /**
     * Produces one record per broker offset in {@code [fromInclusive, toExclusive)}, keyed so the key NAMES the offset
     * the record lands on: {@code "k-<offset>"}. A test tracking keys can then name the LOST offset from a missing
     * key, which is what makes a "a record went missing" failure diagnosable instead of merely red.
     * <p>
     * Distinct from {@link #produceMessages(String, long, String, long)}, whose key sequence restarts at 0 on every
     * call - so a second batch reuses the first batch's keys, and no prefix choice restores the offset
     * correspondence once more than one batch has been produced to the same topic.
     * <p>
     * The correspondence is ASSERTED rather than assumed: every send's {@link RecordMetadata#offset()} must equal the
     * offset its key names. That makes the caller's contract - a SINGLE-partition topic whose end offset is
     * {@code fromInclusive} - fail here, loudly, rather than downstream as a confusing missing-record assertion.
     *
     * @return the keys produced, in offset order
     */
    public List<String> produceOffsetKeyedRange(String topicName, long fromInclusive, long toExclusive)
            throws InterruptedException, ExecutionException {
        log.info("Producing offsets [{}..{}) to {}", fromInclusive, toExclusive, topicName);
        final List<String> keys = new ArrayList<>();
        List<Future<RecordMetadata>> sends = new ArrayList<>();
        try (Producer<String, String> kafkaProducer = createNewProducer(NOT_TRANSACTIONAL)) {
            for (long offset = fromInclusive; offset < toExclusive; offset++) {
                String key = "k-" + offset;
                keys.add(key);
                sends.add(kafkaProducer.send(new ProducerRecord<>(topicName, key, "v-" + offset)));
            }
            log.debug("Finished sending offset-keyed test data");
        }
        // make sure we finish sending before the next stage, and that each record really landed where its key says
        long expectedOffset = fromInclusive;
        for (Future<RecordMetadata> send : sends) {
            RecordMetadata metadata = send.get();
            assertThat(metadata.offset())
                    .describedAs("key k-%s must name the offset it landed on - offset-keyed produce needs a "
                            + "single-partition topic whose end offset is the start of the requested range",
                            expectedOffset)
                    .isEqualTo(expectedOffset);
            expectedOffset++;
        }
        return keys;
    }

    public List<String> produceMessagesWithThrowHeader(String topicName, long numberToSend) throws InterruptedException, ExecutionException {
        log.debug("Producing {} messages to {}", numberToSend, topicName);
        final List<String> expectedKeys = new ArrayList<>();
        List<Future<RecordMetadata>> sends = new ArrayList<>();
        try (Producer<String, String> kafkaProducer = createNewProducer(false)) {

            var mu = new ModelUtils(new PCModuleTestEnv());
            List<ProducerRecord<String, String>> recs = new ArrayList<>();
            for (int i = 0; i < numberToSend; i++) {
                ProducerRecord<String, String> record = new ProducerRecord<>(topicName, "k-" + i, "value-" + i);
                if (i % 2 == 0) {
                    record.headers().add("throw", "true".getBytes());
                }
                recs.add(record);
            }


            for (var record : recs) {
                Future<RecordMetadata> send = kafkaProducer.send(record, (meta, exception) -> {
                    if (exception != null) {
                        log.error("Error sending, ", exception);
                    }
                });
                sends.add(send);
                expectedKeys.add(record.key());
            }
            log.debug("Finished sending test data");
        }
        // make sure we finish sending before next stage
        log.debug("Waiting for broker acks");
        for (Future<RecordMetadata> send : sends) {
            RecordMetadata recordMetadata = send.get();
            boolean b = recordMetadata.hasOffset();
            assertThat(b).isTrue();
        }
        assertThat(sends).hasSize(Math.toIntExact(numberToSend));
        return expectedKeys;
    }

    public ParallelEoSStreamProcessor<String, String> buildPc(ProcessingOrder order, CommitMode commitMode, int maxPoll) {
        return buildPc(order, commitMode, maxPoll, GroupOption.REUSE_GROUP);
    }

    public ParallelEoSStreamProcessor<String, String> buildPc(ProcessingOrder order, CommitMode commitMode, int maxPoll, GroupOption groupOption) {
        Properties consumerProps = new Properties();
        consumerProps.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, maxPoll);
        boolean newConsumerGroup = groupOption.equals(GroupOption.NEW_GROUP);
        KafkaConsumer<String, String> newConsumer = createNewConsumer(newConsumerGroup, consumerProps);
        lastConsumerConstructed = newConsumer;

        var pc = new ParallelEoSStreamProcessor<>(ParallelConsumerOptions.<String, String>builder()
                .ordering(order)
                .consumer(newConsumer)
                .commitMode(commitMode)
                .maxConcurrency(100)
                .build());

        pc.setTimeBetweenCommits(ofSeconds(1));

        // unique per-instance id so concurrent PCs are distinguishable in the logs (see PC_INSTANCE_COUNTER)
        pc.setMyId(Optional.of("PC" + PC_INSTANCE_COUNTER.incrementAndGet()));

        // sanity
        return pc;
    }

    public ParallelEoSStreamProcessor<String, String> buildPc(ProcessingOrder key, GroupOption groupOption) {
        return buildPc(key, PERIODIC_CONSUMER_ASYNCHRONOUS, 500, groupOption);
    }

    public ParallelEoSStreamProcessor<String, String> buildPc(ProcessingOrder key) {
        return buildPc(key, PERIODIC_CONSUMER_ASYNCHRONOUS, 500);
    }

    public KafkaConsumer<String, String> getLastConsumerConstructed() {
        return lastConsumerConstructed;
    }

}
