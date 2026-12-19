package bz.stub.parallelconsumer.integrationTests;

/*-
 * Copyright (C) 2020-2023 Confluent, Inc.
 * Modifications Copyright (C) 2026 Antony Stubbs and contributors
 */

import com.google.common.truth.Truth;
import bz.stub.parallelconsumer.internal.utils.LatchTestUtils;
import bz.stub.parallelconsumer.internal.utils.ThreadUtils;
import bz.stub.parallelconsumer.FakeRuntimeException;
import bz.stub.parallelconsumer.ParallelConsumerOptions;
import bz.stub.parallelconsumer.ParallelConsumerOptions.CommitMode;
import bz.stub.parallelconsumer.ParallelEoSStreamProcessor;
import bz.stub.parallelconsumer.ProvesClaim;
import bz.stub.parallelconsumer.TransactionalClaim;
import bz.stub.parallelconsumer.integrationTests.utils.BrokerCommitAsserter;
import bz.stub.parallelconsumer.internal.PCModule;
import bz.stub.parallelconsumer.internal.ProducerManager;
import bz.stub.parallelconsumer.internal.ProducerWrapper;
import lombok.SneakyThrows;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerGroupMetadata;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.ArgumentMatchers;
import org.mockito.Mockito;
import org.mockito.invocation.InvocationOnMock;

import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static bz.stub.parallelconsumer.ManagedTruth.assertThat;
import static bz.stub.parallelconsumer.integrationTests.utils.KafkaClientUtils.GroupOption.NEW_GROUP;
import static java.time.Duration.ofMillis;
import static java.time.Duration.ofSeconds;
import static org.mockito.ArgumentMatchers.any;
import static org.awaitility.Awaitility.await;
import static pl.tlinkowski.unij.api.UniLists.of;

/**
 * Tests transaction behaviour under timeouts
 *
 * @author Antony Stubbs
 * @see ProducerManager
 * @see bz.stub.parallelconsumer.internal.ProducerManagerTest
 */
@Tag("transactions")
@Slf4j
class TransactionTimeoutsTest extends BrokerIntegrationTest<String, String> {

    private static final int NUMBER_TO_SEND = 5;

    private static final int SMALL_TIMEOUT_MULTIPLIER = 2;
    private static final int LONG_TIMEOUT_MULTIPLIER = 50;

    private static final int OFFSET_TO_ERROR = 12;

    // allow the first offsets to succeed, which we can test
    private static final int OFFSET_TO_GO_SLOW = NUMBER_TO_SEND + 3;

    /**
     * The one record whose success is deliberately deferred into {@link #OFFSET_TO_GO_SLOW}'s lock hold, so
     * that the controller is guaranteed to have something to commit while the lock is held. Any offset of the
     * second batch that is neither the slow one nor the failing one will do.
     */
    private static final int OFFSET_TO_MARK_DIRTY = OFFSET_TO_GO_SLOW + 1;

    /**
     * How long {@link #produceTimeout()}'s injected commit holds the transaction open, and how long after
     * that block begins the output topic is checked.
     * <p>
     * The check must finish well inside the hold. It asserts that nothing new becomes visible <em>while the
     * commit is blocked</em>, so a check that outlives the block is asserting nothing - and worse, it fails,
     * because by then PC is entitled to have committed.
     */
    private static final Duration SLOW_COMMIT_HOLD = ofSeconds(5);

    private static final Duration BLOCKED_WINDOW_CHECK_DELAY = ofSeconds(1);


    private ParallelEoSStreamProcessor<String, String> pc;

    private String originalGroupId;

    BrokerCommitAsserter assertConsumer;

    @SneakyThrows
    void setup(PCModule<String, String> module) {
        setupTopic(TransactionTimeoutsTest.class.getSimpleName());

        pc = new ParallelEoSStreamProcessor<>(module.options(), module);

        getKcu().produceMessages(getTopic(), NUMBER_TO_SEND);

        pc.subscribe(of(getTopic()));

        originalGroupId = getKcu().getConsumer().groupMetadata().groupId();

        assertConsumer = new BrokerCommitAsserter(getTopic(), getKcu().createNewConsumer(NEW_GROUP));
    }

    /**
     * Bounded latch wait for use <em>inside</em> the user function. It deliberately does not throw: an
     * exception here would be caught by PC as a user-function failure and retried, turning a diagnosable
     * setup problem into noise. On timeout it logs and falls through, and the assertion on
     * {@code commitLockAcquisitionAttempted} after the await then names what did not happen.
     */
    @SneakyThrows
    private static void awaitQuietly(CountDownLatch latch) {
        if (!latch.await(20, TimeUnit.SECONDS)) {
            log.error("Latch not released within 20s - the commit/produce-lock overlap this test depends on did not happen");
        }
    }

    private ParallelConsumerOptions.ParallelConsumerOptionsBuilder<String, String> createOptions() {
        return ParallelConsumerOptions.<String, String>builder()
                .consumer(getKcu().createNewConsumer())
                .producer(getKcu().createNewProducer(CommitMode.PERIODIC_TRANSACTIONAL_PRODUCER))
                .commitMode(CommitMode.PERIODIC_TRANSACTIONAL_PRODUCER)
                .commitLockAcquisitionTimeout(ofSeconds(1))
                .defaultMessageRetryDelay(ofMillis(100))
                .produceLockAcquisitionTimeout(ofSeconds(2))
                .commitInterval(ofSeconds(1))
                .allowEagerProcessingDuringTransactionCommit(true);
    }

    static Stream<Arguments> commitTimeoutParams() {
        return Stream.of(Arguments.of(SMALL_TIMEOUT_MULTIPLIER, OFFSET_TO_ERROR, listOf(OFFSET_TO_ERROR)),
                Arguments.of(LONG_TIMEOUT_MULTIPLIER, OFFSET_TO_GO_SLOW, listOf(OFFSET_TO_GO_SLOW, OFFSET_TO_ERROR)));
    }

    /**
     * Tests what happens with the commit stage times out.
     * <p>
     * First sends {@link #NUMBER_TO_SEND} and allows them to commit cleanly. Then sends more records of which one takes
     * too long to process, causing the commit to timeout.
     * <p>
     * Runs with different injected timeout sizes:
     * <p>
     * Sleep time multiplier:
     * <p>
     * {@value #SMALL_TIMEOUT_MULTIPLIER}: triggers a timeout
     * <p>
     * {@value #LONG_TIMEOUT_MULTIPLIER}: triggers a timeout with a much longer deadlock
     * <p>
     * The sleep is timed from the moment the controller enters its commit-lock acquisition, not from when
     * the record acquired the produce lock - so the multiplier is a true margin over
     * {@code commitLockAcquisitionTimeout} rather than a race against it.
     *
     * @param multiple Multiple values - but affect is the same. It's not worth trying to artificially create a scenario
     *                 where the sleep wakes up /after/ the commit lock has timed out - this would affectively be a semi
     *                 happy path, where the result record is produced, in time for the shutdown commit, or times out
     *                 the shutdown commit as well and so the transaction doesn't get committed and will eventually
     *                 abort:
     *                 <p>
     *                 Small value: triggers a timeout, but gets committed in the shutdown commit, since sleep is
     *                 shorter than shutdown timeout - result record is produced and committed as completed.
     *                 <p>
     *                 Large value: same as the small version, but since sleep is longer than the shutdown timeout -
     *                 sleep gets interrupted and committed as incomplete - result record never produced, marked as
     *                 failed and committed as such.
     */
    @SneakyThrows
    @ParameterizedTest()
    @MethodSource("commitTimeoutParams")
    @ProvesClaim(TransactionalClaim.COMMIT_LOCK_TIMEOUT_FAILS_FAST)
    void commitTimeout(int multiple, int expectedHighestSucceededCommittedOffset, List<Integer> expectedIncompletes) {
        var options = createOptions()
                .shutdownTimeout(Duration.ofSeconds(5))
                .allowEagerProcessingDuringTransactionCommit(false)
                .build();

        // The commit-lock timeout this test waits for can only fire while the slow record is holding the
        // produce lock AND the controller is inside its commit-lock acquisition. Nothing in PC guarantees
        // that overlap, and when it is missed PC stays healthy and the await below burns its full 35s. So
        // the test creates the overlap rather than hoping for it - see the two uses in the user function.
        var slowRecordHoldsProduceLock = new CountDownLatch(1);
        var commitLockAcquisitionAttempted = new CountDownLatch(1);

        setup(new PCModule<>(options) {
            private ProducerManager<String, String> instance;

            /**
             * Caching matters: {@link PCModule#producerManager()} caches, and a fresh {@link ProducerManager}
             * per call would mean a fresh {@code producerTransactionLock} - the produce and commit locks would
             * stop being the same lock - and would re-run {@code initTransactions()}.
             */
            @Override
            protected ProducerManager<String, String> producerManager() {
                if (instance == null) {
                    instance = new ProducerManager<>(producerWrap(), consumerManager(), workManager(), options()) {
                        @Override
                        protected void preAcquireOffsetsToCommit() throws java.util.concurrent.TimeoutException, InterruptedException {
                            // Only the attempt made while the slow record holds the lock is the one under test -
                            // the happy-path commits of phase one reach here too, and must not open the latch.
                            if (slowRecordHoldsProduceLock.getCount() == 0) {
                                commitLockAcquisitionAttempted.countDown();
                            }
                            super.preAcquireOffsetsToCommit();
                        }
                    };
                }
                return instance;
            }
        });



        String outputTopic = getTopic() + "-output";
        ensureTopic(outputTopic, 1);

        pc.pollAndProduce(recordContexts -> {
            log.debug("Processing {}", recordContexts.offset());
            long offset = recordContexts.offset();
            if (offset == OFFSET_TO_GO_SLOW) {
                // triggers deadlock as controller can't acquire commit lock fast enough due to this sleeping thread
                log.debug("Processing offset {} - simulating a long processing phase with timeout multiple {}", OFFSET_TO_GO_SLOW, multiple);
                slowRecordHoldsProduceLock.countDown();
                // Hold the produce lock until the controller is actually inside its commit-lock acquisition, so
                // the sleep below is measured FROM THE ATTEMPT. It used to start on lock acquisition instead,
                // which left the trigger only `sleep - commitLockAcquisitionTimeout` of margin - and none at
                // all when the attempt came a commit-interval later. Removing this wait reproduces that:
                // 4/4 failures against a 1500ms-delayed commit attempt, where keeping it passes 4/4.
                awaitQuietly(commitLockAcquisitionAttempted);
                ThreadUtils.sleepQuietly(1000 * multiple);
                log.debug("Processing offset {} - simulating a long processing phase COMPLETE", OFFSET_TO_GO_SLOW);
            } else if (offset == OFFSET_TO_ERROR) {
                throw new FakeRuntimeException("fail");
            } else if (offset == OFFSET_TO_MARK_DIRTY) {
                // The controller only attempts a commit when a record has SUCCEEDED since the last one:
                // PartitionState#onSuccess is the sole caller of recordCompletion, onFailure is a no-op, and
                // wm.isDirty() is AND-ed into the commit gate - requestCommitAsap() cannot override it. So if
                // every other record of this batch finishes before the slow one starts, no commit is attempted
                // at all and no timeout can fire. Delaying this one success into the slow record's lock hold
                // removes that possibility.
                awaitQuietly(slowRecordHoldsProduceLock);
            }
            return new ProducerRecord<>(outputTopic, "output-value,source-offset: " + offset);
        });

        // assert output topic contains records from processing function - so commit must have committed cleanly
        var target = NUMBER_TO_SEND - 1;
        assertConsumer.assertConsumedAtLeastOffset(outputTopic, target); // check a new consumer group can consme the records expected to be committed to the partition

        // send more, upon which offset the pc function will block forever, causing a commit timeout
        getKcu().produceMessages(getTopic(), 10);

        pc.requestCommitAsap();

        // wait until pc dies from commit timeout
        await().atMost(Duration.ofSeconds(35)).untilAsserted(() -> assertThat(pc).isClosedOrFailed());

        // Guard: PC must have died from the commit-lock attempt made WHILE the slow record held the produce
        // lock, not from anything else that happens to mention "timeout". Verified by negative control - drop
        // the countDown in producerManager() above and this fails deterministically, rather than the test
        // returning as an occasional 35s flake.
        Truth.assertWithMessage("controller must have attempted the commit lock while the slow record held the produce lock")
                .that(commitLockAcquisitionAttempted.getCount())
                .isEqualTo(0);

        assertThat(pc).getFailureCause().hasMessageThat().contains("timeout");

        // check what was committed at shutdown to the input topic, re-using same group id as PC, to access what was committed at shutdown commit attempt
        // 2nd commit attempt during shutdown will have succeeded
        var newConsumer = getKcu().createNewConsumer(originalGroupId);

        var assertCommittedToPartition = assertThat(newConsumer).hasCommittedToPartition(getTopic(), partitionNumber);

        assertCommittedToPartition.offset(expectedHighestSucceededCommittedOffset);
        //Check that incompletes match expected - either just failed offset (for case where processing finishes during shutdown timeout)
        // or both offsetToError and offsetToGoVerySlow for case when sleep is longer than shutdown timeout and processing is interrupted by forced thread shutdown.
        assertCommittedToPartition.encodedIncomplete(expectedIncompletes.stream().mapToInt(x->x).toArray());
    }

    /**
     * Tests what happens when there is a timeout trying to acquire to produce lock, due to a commit taking too long
     */
    @SneakyThrows
    @Test
    @ProvesClaim(TransactionalClaim.PRODUCE_LOCK_TIMEOUT_RETRIES_RECORD)
    void produceTimeout() {
        final int OFFSET_TO_PRODUCE_SLOWLY = NUMBER_TO_SEND + 2;

        // Counted down as the slow commit STARTS holding the transaction open - which is what phase 2's
        // at-most check anchors to, so that it runs while the block is in force rather than racing its end.
        CountDownLatch produceLock = new CountDownLatch(1);

        // inject system that causes commit to take too long
        PCModule<String, String> slowCommitModule = new PCModule<>(createOptions().build()) {

            /**
             * Inject a special {@link ProducerWrapper} to manipulate for the test
             *
             * @return
             */
            @Override
            protected ProducerWrapper<String, String> producerWrap() {
                var pw = Mockito.spy(super.producerWrap());

                // inject a long sleep in the commit flow, so simulate a slow commit
                Mockito.doAnswer(this::maybeSleep)
                        .when(pw)
                        .sendOffsetsToTransaction(ArgumentMatchers.anyMap(), any(ConsumerGroupMetadata.class));

                return pw;
            }

            @SneakyThrows
            private Object maybeSleep(InvocationOnMock invocation) {
                // only timeout on 2nd commit
                Map<TopicPartition, OffsetAndMetadata> offsets = (Map<TopicPartition, OffsetAndMetadata>) (invocation.getArguments()[0]);
                OffsetAndMetadata offsetAndMetadata = offsets.get(new TopicPartition(getTopic(), 0));
                long offset = offsetAndMetadata.offset();

                boolean firstCycle = produceLock.getCount() > 0;
                // Keyed on the exact base offset, which assumes offsets 5 and 6 both complete between two
                // commit ticks. Nothing enforces that: a tick landing between them commits for real with a
                // lower base. Never observed in 9 instrumented runs, and left as-is - see the ledger entry.
                if (offset == OFFSET_TO_PRODUCE_SLOWLY && firstCycle) {
                    log.debug("Causing commit to take too long which will trigger produce lock timeout");
                    produceLock.countDown();
                    ThreadUtils.sleepQuietly(SLOW_COMMIT_HOLD.toMillis()); // sleep for some time to simulate timeout
                    log.debug("Causing commit to take too long COMPLETE");
                }

                return invocation.callRealMethod();
            }
        };
        setup(slowCommitModule);


        // pc
        AtomicInteger retryCount = new AtomicInteger();
        final String OUTPUT_TOPIC = getTopic() + "-output";
        ensureTopic(OUTPUT_TOPIC, 1);
        pc.pollAndProduce(recordContexts -> {
            long offset = recordContexts.offset();
            log.debug("Processing {}", recordContexts.offset());
            if (offset == OFFSET_TO_PRODUCE_SLOWLY) {
                int numberOfFailedAttempts = recordContexts.getSingleRecord().getNumberOfFailedAttempts();
                log.debug("Updating failed attempts to {}", numberOfFailedAttempts);
                retryCount.set(numberOfFailedAttempts);

                boolean firstCycle = produceLock.getCount() > 0;
                if (firstCycle) {
                    log.debug("Waiting for commit to start before trying to acquire produce lock");
                    LatchTestUtils.awaitLatch(produceLock);
                    ThreadUtils.sleepQuietly(1000); // block offset for a second for commit flow to reach lock acquisition stage
                }
            }

            return new ProducerRecord<>(OUTPUT_TOPIC, "random");
        });

        //// phase 1 - happy path - send, process, commit
        // assert output topic
        assertConsumer.assertConsumedAtLeastOffset(OUTPUT_TOPIC, NUMBER_TO_SEND - 1); // happy path, all base records committed ok

        //// phase 2 - unhappy path where produce lock times out, but recovers: send, process, block, retry, succeed
        log.debug("Send more records to trigger timeout condition above...");
        final int EXTRA_TO_SEND = 4;
        getKcu().produceMessages(getTopic(), EXTRA_TO_SEND);

        // assert output topic - still has ONLY got the new records due to commit being blocked
        //
        // Anchored to the START of the block, rather than run in the hope of overlapping it. This used to
        // wait a flat 5s from wherever the test happened to reach it, while the block it checks also lasts
        // 5s and starts on PC's own commit cadence - so two 5s windows raced, and the whole margin was
        // `commit tick - assert poll latency`, measured at ~500ms on an idle box. Broker or runner latency
        // ate it, the transaction committed inside the assertion's own poll window, and it surfaced as
        // "headOffset expected to be at most 4, but was 8" - a genuine EOS-looking failure with nothing
        // wrong in PC.
        //
        // The anchor is load-bearing, by negative control: move the check back outside the block (set
        // BLOCKED_WINDOW_CHECK_DELAY past SLOW_COMMIT_HOLD) and this fails 2/2 on the at-most assertion.
        // The original margin was reproduced the same way - 700ms of added latency here failed 3/3, while
        // the same 700ms added before the send passed 3/3, and the fixed test passes 3/3 with it.
        LatchTestUtils.awaitLatch(produceLock);
        assertConsumer.assertConsumedAtMostOffset(OUTPUT_TOPIC, NUMBER_TO_SEND - 1, BLOCKED_WINDOW_CHECK_DELAY); // only base records committed ok to output topic

        // wait for eventually retry on the blocked / slow sending offset
        await().untilAsserted(() -> Truth.assertThat(retryCount.get()).isAtLeast(1));

        // assert output topic
        assertConsumer.assertConsumedAtLeastOffset(OUTPUT_TOPIC, NUMBER_TO_SEND + EXTRA_TO_SEND); // happy path after retry, all records committed and read ok
    }

    static List<Integer> listOf (int... ints){
        return Arrays.stream(ints).boxed().collect(Collectors.toList());
    }

}
