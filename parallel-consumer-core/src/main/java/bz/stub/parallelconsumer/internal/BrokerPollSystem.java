package bz.stub.parallelconsumer.internal;

/*-
 * Copyright (C) 2020-2024 Confluent, Inc.
 * Modifications Copyright (C) 2026 Antony Stubbs and contributors
 */

import bz.stub.parallelconsumer.ParallelConsumerOptions;
import bz.stub.parallelconsumer.ParallelConsumerOptions.CommitMode;
import bz.stub.parallelconsumer.metrics.PCMetrics;
import bz.stub.parallelconsumer.metrics.PCMetricsDef;
import bz.stub.parallelconsumer.state.WorkManager;
import io.micrometer.core.instrument.Gauge;
import lombok.Getter;
import lombok.Setter;
import lombok.SneakyThrows;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.MDC;

import javax.naming.InitialContext;
import javax.naming.NamingException;
import java.time.Duration;
import java.util.HashSet;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.*;

import static bz.stub.parallelconsumer.internal.utils.StringUtils.msg;
import static bz.stub.parallelconsumer.internal.AbstractParallelEoSStreamProcessor.DEFAULT_TIMEOUT;
import static bz.stub.parallelconsumer.internal.AbstractParallelEoSStreamProcessor.MDC_INSTANCE_ID;
import static bz.stub.parallelconsumer.internal.State.*;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static bz.stub.parallelconsumer.internal.utils.ThrowableUtils.logWithoutEscaping;

/**
 * Subsystem for polling the broker for messages.
 *
 * @param <K>
 * @param <V>
 */
@Slf4j
public class BrokerPollSystem<K, V> implements OffsetCommitter {

    private final ConsumerManager<K, V> consumerManager;

    /**
     * The single source of truth for this subsystem's lifecycle. Volatile: mutated by the control thread
     * (drain / close transitions) and read by the poll thread's loop and by {@link ConsumerManager}'s
     * {@link #isCloseInProgress()} signal (potentially from committer threads).
     */
    private volatile State runState = RUNNING;

    private Optional<Future<Boolean>> pollControlThreadFuture = Optional.empty();

    /**
     * Whether we currently have the consumer's partitions paused for back pressure - <b>derived from
     * Kafka, never mirrored</b>.
     * <p>
     * This used to be a {@code boolean} field kept in step with {@code consumer.pause()} /
     * {@code resume()} calls, and it could not be kept in step. Kafka clears its pause state for
     * every partition on an <b>eager</b> rebalance (the assignment map is replaced - see
     * {@code SubscriptionState.assignFromSubscribed}) but <b>keeps</b> it for partitions retained
     * across a <b>cooperative</b> one, because that method reuses the existing per-partition state
     * object and {@code TopicPartitionState} holds the {@code paused} boolean. A mirror therefore had
     * to model both protocols correctly and stay correct as Kafka changes.
     * <p>
     * Asking Kafka makes the protocol irrelevant and the logic self-correcting: after a cooperative
     * rebalance the retained partitions are still paused, so this reports true and
     * {@link #resumeIfPaused(Set)} resumes them; after an eager one Kafka has already cleared them,
     * so this reports false and there is nothing to do. No reset hook is needed on assignment, and
     * adding one is the mistake this shape exists to prevent - it is right for eager and leaves
     * cooperative permanently paused, which is consumption stopping with no error.
     * <p>
     * The other half of cooperative: partitions <b>added</b> by the rebalance arrive unpaused, so
     * "paused" here means "some are", not "all are". {@link #doPause(Set)} owns closing that gap
     * (it pauses whatever of the assignment is not yet paused) - see its javadoc for the incident.
     * <p>
     * <b>Poll thread only.</b> {@code consumer.paused()} is a consumer call and {@code KafkaConsumer}
     * is not thread-safe. The control thread must use
     * {@link #isSubscriptionsPausedForBackPressure()} instead, which reads the per-poll cache.
     */
    private boolean subscriptionsArePausedForBackPressure() {
        return !consumerManager.paused().isEmpty();
    }

    /**
     * As {@link #subscriptionsArePausedForBackPressure()}, but safe to call from the <b>control</b>
     * thread, which may not touch the consumer.
     * <p>
     * Reads {@link ConsumerManager}'s paused-partition cache, refreshed once per poll. That staleness
     * is acceptable here and only here: its callers are heuristics - waking a poller that has already
     * resumed costs nothing. Do not use it to decide whether to pause or resume.
     */
    public boolean isSubscriptionsPausedForBackPressure() {
        return getPausedPartitionCountForBackPressure() > 0;
    }

    /**
     * As {@link #isSubscriptionsPausedForBackPressure()}, but the count rather than the predicate - what an
     * operator-facing report needs in order to say how far back-pressure has actually gone, rather than only that it
     * has. Same cache, same staleness, same restriction on what it may be used to decide.
     */
    public int getPausedPartitionCountForBackPressure() {
        return consumerManager.getPausedPartitionSize();
    }

    private final AbstractParallelEoSStreamProcessor<K, V> pc;

    private Optional<ConsumerOffsetCommitter<K, V>> committer = Optional.empty();

    /**
     * Note how this relates to {@link BrokerPollSystem#getLongPollTimeout()} - if longPollTimeout is high and loading
     * factor is low, there may not be enough messages queued up to satisfy demand.
     */
    @Setter
    @Getter
    private static Duration longPollTimeout = Duration.ofMillis(2000);

    private final WorkManager<K, V> wm;

    private final PCMetrics pcMetrics;

    private Gauge statusGauge;
    private Gauge numPausedPartitionsGauge;

    public BrokerPollSystem(ConsumerManager<K, V> consumerMgr, WorkManager<K, V> wm, AbstractParallelEoSStreamProcessor<K, V> pc, final ParallelConsumerOptions<K, V> options) {
        this.wm = wm;
        this.pc = pc;

        this.consumerManager = consumerMgr;

        // ConsumerManager holds no lifecycle state of its own - it derives "should abort retries/polling"
        // from this subsystem's runState (single source of truth). A duplicated shutdown flag here
        // previously desynced from the lifecycle (set at drain instead of close) and caused the
        // drain-path busy-spin / zombie-member defect.
        // See docs/solutions/test-flakiness/pc-silent-stall-under-contention-2026-07-29.md
        consumerMgr.setCloseInProgressSignal(this::isCloseInProgress);

        switch (options.getCommitMode()) {
            case PERIODIC_CONSUMER_SYNC, PERIODIC_CONSUMER_ASYNCHRONOUS -> {
                ConsumerOffsetCommitter<K, V> consumerCommitter = new ConsumerOffsetCommitter<>(consumerMgr, wm, options);
                committer = Optional.of(consumerCommitter);
            }
        }
        pcMetrics = pc.getModule().pcMetrics();
        initMetrics();
    }

    private void initMetrics() {
        statusGauge = pcMetrics.gaugeFromMetricDef(PCMetricsDef.PC_POLLER_STATUS, this, poller -> poller.runState.getValue());
        numPausedPartitionsGauge = pcMetrics.gaugeFromMetricDef(PCMetricsDef.NUM_PAUSED_PARTITIONS,
                this.consumerManager, ConsumerManager::getPausedPartitionSize);
    }

    /**
     * Looks up the container-managed executor by JNDI name, falling back to a Java SE single-thread executor when
     * there is no container to ask.
     * <p>
     * Split out so the {@code BanJNDI} suppression covers the lookup and nothing else. It is deliberately not shared
     * with the near-identical lookup in {@link AbstractParallelEoSStreamProcessor}: the two log different messages
     * under different logger names, and that text is what an operator greps for when a container executor was not
     * picked up.
     */
    // BanJNDI: same managed-executor lookup as AbstractParallelEoSStreamProcessor#setupWorkerPool, same reasoning.
    @SuppressWarnings("BanJNDI")
    private static ExecutorService lookupManagedExecutor(String managedExecutorService) {
        try {
            return InitialContext.doLookup(managedExecutorService);
        } catch (NamingException e) {
            log.debug("Couldn't look up an execution service, falling back to Java SE Thread", e);
            return Executors.newSingleThreadExecutor();
        }
    }

    public void start(String managedExecutorService) {
        ExecutorService executorService = lookupManagedExecutor(managedExecutorService);
        Future<Boolean> submit = executorService.submit(this::controlLoop);
        this.pollControlThreadFuture = Optional.of(submit);
    }

    public void supervise() {
        if (pollControlThreadFuture.isPresent()) {
            Future<Boolean> booleanFuture = pollControlThreadFuture.get();
            if (booleanFuture.isCancelled() || booleanFuture.isDone()) {
                try {
                    booleanFuture.get();
                } catch (Exception e) {
                    throw new PCInternalRuntimeException("Error in " + BrokerPollSystem.class.getSimpleName() + " system.", e);
                }
            }
        }
    }

    /**
     * @return true if closed cleanly
     */
    private boolean controlLoop() throws TimeoutException, InterruptedException {
        Thread.currentThread().setName("pc-broker-poll");
        // this thread serves exactly one PC instance for its whole life, so adopt the caller's context outright
        pc.getMdcPropagation().adopt(pc.callersDiagnosticContext);
        pc.getMyId().ifPresent(id -> {
            Thread.currentThread().setName("pc-broker-poll-" + id);
            MDC.put(MDC_INSTANCE_ID, id);
        });
        log.trace("Broker poll control loop start");
        committer.ifPresent(ConsumerOffsetCommitter::claim);
        try {
            while (runState != CLOSED) {
                handlePoll();

                maybeDoCommit();

                switch (runState) {
                    case DRAINING -> {
                        doPause();
                    }
                    case CLOSING -> {
                        doClose();
                    }
                }
            }
            log.debug("Broker poller thread finished normally, returning OK (true) to future...");
            return true;
        } catch (Exception | Error e) {
            // Error as well (astubbs#539): a NoClassDefFoundError escaped an Exception-only catch, skipping the
            // notify below, so a control thread already waiting on a commit response sat out its full timeout and
            // then reported the timeout rather than this.
            // reachable with a USER-supplied throwable: a user rebalance listener that throws is wrapped in
            // ExceptionInUserFunctionException and propagates out through consumer.poll() to here, so rendering it
            // runs the user's getCause/getMessage inside the logging binding - and the notify below must happen
            // whatever the logger does with it
            logWithoutEscaping(e, () -> log.error("Unknown error", e));
            // This thread is the only producer of commit responses, so tell the committer before
            // unwinding: a control thread already blocked in ConsumerOffsetCommitter#commitAndWait
            // cannot discover this by waiting, and would otherwise wait out the whole
            // offsetCommitTimeout only to report the symptom instead of this. Deliberately only on
            // the exceptional exit - a normal exit is the coordinated shutdown path, which has its
            // own handling. See astubbs#177, confluentinc#833.
            committer.ifPresent(c -> c.notifyPollerDied(e));
            throw e;
        }
    }

    private void handlePoll() {
        log.trace("Loop: Broker poller: ({})", runState);
        if (runState == RUNNING || runState == DRAINING) { // if draining - subs will be paused, so use this to just sleep
            var polledRecords = pollBrokerForRecords();
            int count = polledRecords.count();
            log.debug("Got {} records in poll result", count);

            if (count > 0) {
                log.trace("Loop: Register work");
                pc.registerWork(polledRecords);
            }
        }
    }

    private void doClose() {
        log.debug("Doing close...");
        doPause();
        maybeCloseConsumerManager();
        runState = CLOSED;
    }

    /**
     * To keep things simple, make sure the correct thread which can make a commit, is the one to close the consumer.
     * This way, if partitions are revoked, the commit can be made inline.
     */
    private void maybeCloseConsumerManager() {
        if (isResponsibleForCommits()) {
            log.debug("Closing {}, first closing consumer...", this.getClass().getSimpleName());
            this.consumerManager.close(DEFAULT_TIMEOUT);
            log.debug("Consumer closed.");
        }
    }

    private boolean isResponsibleForCommits() {
        return committer.isPresent();
    }

    /**
     * Has the poll thread finished <b>without</b> the consumer having been closed - so that whoever is closing
     * the instance must close it instead?
     * <p>
     * <b>Why this exists.</b> {@link #maybeCloseConsumerManager()} above and
     * {@code AbstractParallelEoSStreamProcessor.maybeCloseConsumer} split the consumer close by commit mode, and
     * that split assumes the designated closer is <em>alive</em> at close time. When the poll thread dies - any
     * exception escaping {@link #controlLoop()} - it never reaches {@code doClose}, and in the consumer-commit
     * modes the split then left nobody: no {@code consumer.close()}, so no LeaveGroup, so the member's partitions
     * stayed assigned to a dead instance until {@code max.poll.interval.ms} expired.
     * <p>
     * <b>This is not a reconciliation of the two {@code isResponsibleForCommits()} methods.</b> They are an XOR
     * over commit mode and they have never disagreed - see
     * {@code docs/solutions/architecture-patterns/two-threads-one-consumer-why-the-commit-seam-keeps-deadlocking.md},
     * which warns specifically against "fixing" them. What is added here is the case neither of them can express:
     * the designated closer is dead.
     * <p>
     * <b>Derived, never mirrored.</b> Both halves are read from state this class already owns, because a copy of
     * "the consumer is closed" would be a synchronisation contract nobody wrote
     * ({@code docs/solutions/architecture-patterns/a-mirror-of-state-another-component-owns-is-a-contract-nobody-wrote.md}).
     * {@code runState} reaches {@link State#CLOSED} at exactly one place - the statement after
     * {@link #maybeCloseConsumerManager()} in {@link #doClose()} - so "this system closed it" is
     * {@code CLOSED && isResponsibleForCommits()} with nothing to keep in step. It is {@code volatile}, and the
     * future completing is itself the happens-before edge for everything the poll thread did.
     * <p>
     * <b>Deliberately false while the poll thread is still alive</b>, which is the {@code closeAndWait}-timed-out
     * case. Answering "yes, go ahead" there would hand the control thread a consumer another thread is actively
     * polling - the data race {@link ThreadConfinedConsumer} exists to prevent - so this reports only what it can
     * prove.
     * <p>
     * <b>It also fires on a close that STARTED and threw</b>, not only on a poll thread that never reached
     * {@code doClose}: {@code runState = CLOSED} is the statement <em>after</em>
     * {@link #maybeCloseConsumerManager()}, so anything thrown out of that call leaves {@code runState} short of
     * {@code CLOSED} and the poll thread dead. That is deliberate and is the useful answer in both halves of the
     * case. If the throw came before {@link ConsumerManager#close(Duration)} claimed ownership, the consumer is
     * genuinely still open and the control thread's retry closes it - which is the whole point. If it came from
     * the guarded {@code consumer.close()} itself, the dead poll thread still holds ownership,
     * {@code tryClaimOwnership()} refuses to steal it, and the retry lands on the warning that already explains
     * the cost rather than closing a consumer twice. Characterised by
     * {@code PollerDeathClosesTheConsumerTest.aCloseThatStartedAndThrewIsNotRetriedIntoASecondClose}, which
     * records that behaviour but - unlike its sibling arm - does not go red without this predicate, and says so
     * itself. So this paragraph is where the reasoning lives; the test only stops it changing unnoticed.
     *
     * @return true when the poll thread has ended (or never started) and this system did not close the consumer
     */
    public boolean pollThreadEndedWithoutClosingTheConsumer() {
        boolean pollThreadFinished = pollControlThreadFuture.map(Future::isDone).orElse(true);
        boolean thisSystemClosedIt = runState == CLOSED && isResponsibleForCommits();
        return pollThreadFinished && !thisSystemClosedIt;
    }

    private EpochAndRecordsMap<K, V> pollBrokerForRecords() {

        checkStateForPausingSubscriptions();

        if (log.isDebugEnabled()) {
            log.debug("Subscriptions are paused: {}", subscriptionsArePausedForBackPressure());
        }

        boolean pollTimeoutNormally = runState == RUNNING || runState == DRAINING;
        Duration thisLongPollTimeout = pollTimeoutNormally ? BrokerPollSystem.longPollTimeout
                : Duration.ofMillis(1); // Can't use Duration.ZERO - this causes Object#wait to wait forever

        log.debug("Long polling broker with timeout {}, might appear to sleep here if subs are paused, or no data available on broker. Run state: {}", thisLongPollTimeout, runState);
        ConsumerRecords<K, V> poll = consumerManager.poll(thisLongPollTimeout);

        log.debug("Poll completed");

        // Build the records map, and take the fetch's own high watermark with it while we are still on the thread
        // that owns the consumer - see ConsumerManager#logEndOffsetIfKnownWithoutBlocking. The control thread cannot
        // ask this question later: the consumer is confined here, and by then the answer would belong to a different
        // fetch.
        return new EpochAndRecordsMap<>(poll, wm.getPm(), consumerManager::logEndOffsetIfKnownWithoutBlocking);
    }

    private void checkStateForPausingSubscriptions() {
        if (runState == DRAINING) {
            doPause();
        } else {
            managePauseOfSubscription();
        }
    }

    /**
     * Will begin the shutdown process, eventually closing itself once drained
     */
    public void drain() {
        // Deliberately does NOT stop the ConsumerManager: while DRAINING, the poller must keep calling
        // consumer.poll() - the paused long poll is this loop's sleep (see the comment in handlePoll),
        // and polling is what keeps this member rebalance-responsive. A member that stops polling
        // busy-spins the loop and zombie-holds its partition assignment (background heartbeats keep it
        // "alive") until max.poll.interval.ms - starving same-group siblings.
        // See docs/solutions/test-flakiness/pc-silent-stall-under-contention-2026-07-29.md
        // idempotent
        if (runState != State.DRAINING) {
            log.debug("Signaling poll system to drain, waking up consumer...");
            runState = State.DRAINING;
            consumerManager.wakeup();
        }
    }

    private final RateLimiter pauseLimiter = new RateLimiter(1);

    private void doPauseMaybe(Set<TopicPartition> pausedNow) {
        // idempotent
        if (!pausedNow.isEmpty()) {
            // Already throttling - but NOT necessarily with the whole assignment paused. A cooperative rebalance
            // hands us newly-added partitions unpaused while the retained ones stay paused, so top those up now.
            // Deliberately outside the rate limiter: the limiter damps pause/resume flapping, and this is no
            // transition - we are already paused, only some partitions slipped out of it. Waiting out the limiter
            // would leave the new partition fetching unthrottled for up to its whole window.
            doPause(pausedNow);
        } else {
            if (pauseLimiter.couldPerform()) {
                pauseLimiter.performIfNotLimited(() -> {
                    doPause(pausedNow);
                });
            } else {
                if (log.isDebugEnabled()) {
                    log.debug("Should pause but pause rate limit exceeded {} vs {}.",
                            pauseLimiter.getElapsedDuration(),
                            pauseLimiter.getRate());
                }
            }
        }
    }

    /**
     * Pause all assignments
     */
    private void doPause() {
        doPause(consumerManager.paused());
    }

    /**
     * Pause every assigned partition that is not already paused.
     * <p>
     * <b>"Something is paused" is not "everything is paused".</b> This used to return early whenever
     * {@code pausedNow} was non-empty, which is only equivalent while the assignment never changes underneath a
     * pause. Under the COOPERATIVE protocol it does: Kafka keeps retained partitions paused
     * ({@code SubscriptionState.assignFromSubscribed} reuses their state) but creates the newly-added ones
     * unpaused. The early return then left those new partitions fetching with no back pressure at all, while the
     * retained ones stayed paused until the new partitions' entire backlog had been buffered and drained. With a
     * large backlog on the new partition that is hours of frozen partitions with growing lag, while the instance
     * looks healthy and keeps processing at full speed. This is the cooperative case of astubbs#119
     * (confluentinc#857), whose reporters note it is "even more visible" under cooperative rebalancing.
     * <p>
     * Pausing the difference restores the invariant {@link #resumeIfPaused(Set)} relies on - the assignment is
     * either all paused or all unpaused - and it stays derived from Kafka rather than mirrored: nothing is
     * remembered between passes, so there is still no assignment hook to keep correct.
     */
    private void doPause(Set<TopicPartition> pausedNow) {
        Set<TopicPartition> assignment = consumerManager.assignment();
        if (pausedNow.isEmpty()) {
            log.debug("Pausing subs");
            consumerManager.pause(assignment);
            return;
        }
        Set<TopicPartition> notYetPaused = new HashSet<>(assignment);
        notYetPaused.removeAll(pausedNow);
        if (notYetPaused.isEmpty()) {
            log.trace("Already paused, skipping");
        } else {
            log.debug("Throttling, but {} assigned partition(s) are not paused (added by a cooperative rebalance?) - pausing them too: {}",
                    notYetPaused.size(), notYetPaused);
            consumerManager.pause(notYetPaused);
        }
    }

    public void closeAndWait() throws TimeoutException, ExecutionException {
        log.debug("Requesting broker polling system to close...");
        transitionToClosing();
        if (pollControlThreadFuture.isPresent()) {
            log.debug("Wait for loop to finish ending...");
            Future<Boolean> pollControlResult = pollControlThreadFuture.get();
            boolean interrupted = true;
            while (interrupted) {
                try {
                    Boolean pollShutdownSuccess = pollControlResult.get(DEFAULT_TIMEOUT.toMillis(), MILLISECONDS);
                    interrupted = false;
                    if (!pollShutdownSuccess) {
                        log.warn("Broker poll control thread not closed cleanly.");
                    }
                } catch (InterruptedException e) {
                    log.debug("Interrupted waiting for broker poller thread to finish", e);
                } catch (ExecutionException | TimeoutException e) {
                    // same reachability one hop further out - e wraps whatever killed the poll thread, including the
                    // user rebalance listener case above
                    logWithoutEscaping(e, () ->
                            log.error("Execution or timeout exception waiting for broker poller thread to finish", e));
                    throw e;
                }
            }
        }
        log.debug("Broker poll system finished closing");
    }

    private void transitionToClosing() {
        log.debug("Poller transitioning to closing, waking up consumer");
        // setting CLOSING is itself the stop signal - ConsumerManager's closeInProgressSignal reads this
        // runState; set it before the wakeup so an aborted poll observes it
        runState = State.CLOSING;
        consumerManager.wakeup();
    }

    /**
     * True once this poll system has begun its final close ({@link State#CLOSING} / {@link State#CLOSED}).
     * Wired into {@link ConsumerManager} as its abort signal, so that class needs no lifecycle state of
     * its own. NOT true while merely {@link State#DRAINING} - a draining consumer must keep polling.
     */
    private boolean isCloseInProgress() {
        return runState == CLOSING || runState == CLOSED;
    }

    /**
     * If we are currently processing too many records, we must stop polling for more from the broker. But we must also
     * make sure we maintain the keep alive with the broker so as not to cause a rebalance.
     */
    /**
     * <b>Diagnostic observation of Kafka's pause state. NOTHING READS THIS TO DECIDE ANYTHING, and
     * nothing may start.</b>
     *
     * <p>Read the comment inside {@link #managePauseOfSubscription()} before touching this. A
     * {@code volatile} field holding pause state is precisely the mirror confluentinc#857's
     * back-pressure work deleted, on the grounds that it is a copy of a fact Kafka owns whose
     * upkeep contract was written nowhere. This is not that, and the difference is not the type - it
     * is that <b>this value has no consumer</b>. The moment a control path branches on it, it stops
     * being an observation and becomes the mirror again, with all of that mirror's rebalance-protocol
     * problems back.
     *
     * <p><b>Staleness is expected and is why the timestamp is here.</b> A mirror has to be right; an
     * observation only has to say when it was taken. A reader seeing "observed 40s ago" knows to
     * distrust it, which is the property the mirror could never offer.
     *
     * <p>It exists because "the consumer is idle" has two opposite causes - paused, or not being
     * given work - and no instrument could tell them apart. {@code consumer.paused()} cannot be
     * called from a diagnostic on another thread: {@code KafkaConsumer} is not thread-safe and
     * {@code ThreadConfinedConsumer}'s guard rejects it, correctly. So the answer has to be recorded
     * BY the poll thread, and this is the one place per pass that already has it in hand at no extra
     * consumer call.
     *
     * <p>{@code -1} means never observed - distinct from zero, which means observed and none paused.
     */
    private volatile int diagnosticPausedPartitionCount = -1;

    /** Wall clock of the observation above; meaningless while the count is {@code -1}. */
    private volatile long diagnosticPausedObservedAtMs = 0L;

    /**
     * One line describing what the poll thread last saw of Kafka's pause state, for an assertion
     * message or a stall report. Safe to call from any thread - it reads the two fields above and
     * makes no consumer call.
     */
    public String describePauseObservation() {
        int count = diagnosticPausedPartitionCount;
        if (count < 0) {
            return "pausedPartitions=NEVER-OBSERVED (poll thread has not completed a pause pass)";
        }
        long ageMs = System.currentTimeMillis() - diagnosticPausedObservedAtMs;
        return "pausedPartitions=" + count + " (observed " + ageMs + "ms ago)";
    }

    private void managePauseOfSubscription() {
        // Read Kafka's pause state ONCE per pass and hand it down, rather than each check asking
        // again. Deriving the answer from the consumer instead of mirroring it in a field is what
        // makes the rebalance protocols irrelevant (see subscriptionsArePausedForBackPressure), but
        // consumer.paused() is a real call on the poll thread's hot path, and this method plus the
        // three below were making three to five of them per loop iteration.
        //
        // A PARAMETER rather than a field on purpose: a local cannot outlive the pass, so there is
        // no invalidation to get wrong and nothing that can go stale between iterations - which is
        // exactly the failure mode of the mirror this replaced. It is also strictly fewer calls than
        // before in the resume path, which used to fetch the set a second time to act on it.
        Set<TopicPartition> pausedNow = consumerManager.paused();
        // Diagnostic only - see diagnosticPausedPartitionCount. Recorded here because this is the one
        // place per pass that already holds the set, so observing it costs no extra consumer call.
        diagnosticPausedPartitionCount = pausedNow.size();
        diagnosticPausedObservedAtMs = System.currentTimeMillis();
        boolean shouldThrottle = shouldThrottle();
        if (log.isTraceEnabled()) {
            log.trace("Need to throttle: {}, pausedForBackPressure={}", shouldThrottle, !pausedNow.isEmpty());
        }
        if (shouldThrottle) {
            doPauseMaybe(pausedNow);
        } else {
            resumeIfPaused(pausedNow);
        }
    }

    /**
     * Has no flap limit, always resume if we need to
     */
    private void resumeIfPaused(Set<TopicPartition> pausedNow) {
        // idempotent, and self-correcting: whatever Kafka still has paused is what gets resumed,
        // whether we paused it or it survived a cooperative rebalance.
        if (!pausedNow.isEmpty()) {
            log.debug("Resuming consumer, waking up");
            consumerManager.resume(pausedNow);
            // trigger consumer to perform a new poll without the assignments paused, otherwise it will continue to long poll on nothing
            consumerManager.wakeup();
        }
    }

    private boolean shouldThrottle() {
        return wm.shouldThrottle();
    }

    /**
     * Optionally blocks. Threadsafe
     *
     * @see CommitMode
     */
    @SneakyThrows
    @Override
    public void retrieveOffsetsAndCommit() {
        if (runState == RUNNING || runState == DRAINING || runState == CLOSING) {
            // {@link Optional#ifPresentOrElse} only @since 9
            ConsumerOffsetCommitter<K, V> committer = this.committer.orElseThrow(() -> {
                // shouldn't be here
                throw new IllegalStateException("No committer configured");
            });
            committer.commit();
        } else {
            throw new IllegalStateException(msg("Can't commit - not running (state: {}", runState));
        }
    }

    /**
     * Will silently skip if not configured with a committer
     */
    private void maybeDoCommit() throws TimeoutException, InterruptedException {
        if (committer.isPresent()) {
            committer.get().maybeDoCommit();
        }
    }

    /**
     * Wakeup if colling the broker
     */
    public void wakeupIfPaused() {
        if (isSubscriptionsPausedForBackPressure())
            consumerManager.wakeup();
    }

    /**
     * Pause polling from the underlying Kafka Broker.
     * <p>
     * Note: If the poll system is currently not in state
     * {@link bz.stub.parallelconsumer.internal.State#RUNNING running}, calling this method will be a no-op.
     * </p>
     */
    public void pausePollingAndWorkRegistrationIfRunning() {
        if (this.runState == RUNNING) {
            log.info("Transitioning broker poll system to state paused.");
            this.runState = PAUSED;
        } else {
            log.info("Skipping transition of broker poll system to state paused. Current state is {}.", this.runState);
        }
    }

    /**
     * Resume polling from the underlying Kafka Broker.
     * <p>
     * Note: If the poll system is currently not in state
     * {@link bz.stub.parallelconsumer.internal.State#PAUSED paused}, calling this method will be a no-op.
     * </p>
     */
    public void resumePollingAndWorkRegistrationIfPaused() {
        if (this.runState == PAUSED) {
            log.info("Transitioning broker poll system to state running.");
            this.runState = RUNNING;
        } else {
            log.info("Skipping transition of broker poll system to state running. Current state is {}.", this.runState);
        }
    }

    /**
     * Returns cached view of paused partition size. Useful for testing and monitoring by wrapping application / user
     * code.
     *
     * @return number of paused partitions
     */
    public int getPausedPartitionSize() {
        return consumerManager.getPausedPartitionSize();
    }
}
