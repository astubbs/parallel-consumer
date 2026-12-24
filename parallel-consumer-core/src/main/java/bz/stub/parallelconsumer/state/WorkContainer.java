package bz.stub.parallelconsumer.state;

/*-
 * Copyright (C) 2020-2024 Confluent, Inc.
 * Modifications Copyright (C) 2026 Antony Stubbs and contributors
 */

import bz.stub.parallelconsumer.internal.utils.ThrowableUtils;
import bz.stub.parallelconsumer.PCRetriableException;
import bz.stub.parallelconsumer.RecordContext;
import bz.stub.parallelconsumer.internal.PCModule;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.NonNull;
import lombok.Setter;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.Temporal;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static bz.stub.parallelconsumer.internal.utils.KafkaUtils.toTopicPartition;
import static java.util.Optional.of;

/**
 * Context object for a given {@link ConsumerRecord}, carrying completion status, various time stamps, retry data etc..
 * <p>
 * <b>Equality is IDENTITY - this class deliberately overrides neither {@code equals} nor {@code hashCode}.</b> Two
 * containers can exist for one offset at the same time: a stale one left over from before a rebalance and the fresh
 * replacement the controller admitted for the same record afterwards. They are different <em>flights</em> of the same
 * record and every value-conditional collection operation the JDK offers - {@link java.util.Map#remove(Object, Object)},
 * {@link java.util.Map#replace(Object, Object, Object)}, {@code computeIfPresent}'s removal path, {@code Set.remove} -
 * has to be able to tell them apart. It cannot if equality is by coordinates, because the collection's idea of "the
 * one I inspected" is exactly the value type's {@code equals}: with topic/partition/offset equality, a
 * compare-and-remove asked about the stale container answers yes about the replacement and evicts it, losing the
 * record. That was the shape of astubbs/parallel-consumer#468, and the engine had already worked around the equality
 * everywhere it mattered ({@link ProcessingShard#isResident} compares with {@code !=};
 * {@code ExternalEngine.holdingDispatchPermit} is an {@link java.util.IdentityHashMap}-backed set) rather than using
 * it. See
 * {@code docs/solutions/logic-errors/a-by-key-removal-cannot-say-which-container-it-meant-2026-09-07.md}.
 * <p>
 * <b>{@link #compareTo(WorkContainer)} orders by topic, partition and offset, and is therefore NOT consistent with
 * equals - deliberately.</b> {@link Comparable} only <em>recommends</em> that consistency; it is required by the
 * contracts of {@link java.util.SortedSet} and {@link java.util.SortedMap}, so a raw container may not be used as an
 * element or key of one. Nothing does: {@link RetryQueue} sorts by its own {@code WorkContainerSortKey} and
 * de-duplicates by its own {@code WorkContainerKey}, which is what makes the ordering safe to keep while equality
 * becomes identity. Ordering exists to sort records for retry and for display; identifying a container is a different
 * question and this class now answers the two separately.
 * <p>
 * <b>{@link bz.stub.parallelconsumer.RecordContext} equality changes with this</b>, because its Lombok
 * {@code @EqualsAndHashCode} covers the container it wraps: two contexts built from different containers for the same
 * record no longer compare equal. That is public API, and a breaking change in {@code 0.6.0.0}: the record of it is
 * the commit that made it, on astubbs/parallel-consumer#468, which is where the release notes for that line are
 * generated from.
 *
 * @author Antony Stubbs
 */
@Slf4j
public class WorkContainer<K, V> implements Comparable<WorkContainer<K, V>> {

    static final String DEFAULT_TYPE = "DEFAULT";

    /**
     * Where a record is in its execution lifecycle, as one value.
     * <p>
     * <pre>
     *     AVAILABLE  --claim-->  IN_FLIGHT  --verdict-->  IN_FLIGHT_SUCCEEDED  --land-->  SUCCEEDED (terminal)
     *          ^                     |                    IN_FLIGHT_FAILED     --land-->  FAILED
     *          |                     +--no verdict------------------------------land-->  AVAILABLE (abandoned)
     *          +----------------------------------------claim, once the retry delay passes-----------+
     * </pre>
     * <p>
     * <b>Two dimensions, one value.</b> A record is either out at a worker or it is not, and it either carries a
     * verdict or it does not; those two questions used to be answered by two fields, and a claim that re-validated
     * only one of them is what let an already-succeeded record be delivered again. These six states are that pair
     * of questions crossed, and every one of them is a situation the code already reaches - in particular the two
     * {@code IN_FLIGHT_*} states, which is where a record sits between the worker recording its verdict and the
     * controller returning it. Collapsing those would make an outstanding record look parked to the revocation
     * sweep.
     * <p>
     * <b>The retry delay is deliberately NOT a state.</b> A delay expires because a clock passed a point, and
     * nothing fires a transition when that happens - so {@link #FAILED} covers both "waiting" and "due", and
     * {@link WorkContainer#isDelayPassed()} separates them at the moment of asking. That term is safe to read
     * outside the atomic: only the holder of a claim can write the retry deadline, a {@link #FAILED} record has no
     * holder, and time only ever moves one way.
     *
     * @author Antony Stubbs
     * @see WorkContainer#onQueueingForExecution()
     */
    public enum ExecutionState {

        /** Free, carrying no verdict: a fresh record, or one returned without a verdict at all. Claimable. */
        AVAILABLE(false, null),

        /** Out at a worker, which has not reported yet. */
        IN_FLIGHT(true, null),

        /** The user function succeeded; the controller has not taken the record back yet. */
        IN_FLIGHT_SUCCEEDED(true, Boolean.TRUE),

        /** The user function failed; the controller has not taken the record back yet. */
        IN_FLIGHT_FAILED(true, Boolean.FALSE),

        /** Succeeded and returned. <b>Terminal</b> - a claim from here is always refused. */
        SUCCEEDED(false, Boolean.TRUE),

        /** Failed and returned. Claimable again, but only once its retry delay has passed. */
        FAILED(false, Boolean.FALSE);

        private final boolean inFlight;

        private final Optional<Boolean> verdict;

        ExecutionState(boolean inFlight, Boolean verdict) {
            this.inFlight = inFlight;
            this.verdict = Optional.ofNullable(verdict);
        }

        /** @return true while the record is out at a worker and has not been returned to the controller */
        public boolean isInFlight() {
            return inFlight;
        }

        /**
         * @return true, false, or empty when the user function has not reported on this delivery
         */
        public Optional<Boolean> getVerdict() {
            return verdict;
        }

        /**
         * @return true when a claim may be attempted from this state - the state half of the decision; the retry
         *         delay is the other half
         */
        boolean isClaimable() {
            return this == AVAILABLE || this == FAILED;
        }

        /**
         * @return the state this delivery leaves behind when it is returned to the controller, keeping whatever
         *         verdict it carries. Only meaningful while {@link #isInFlight()}.
         */
        ExecutionState afterFlightEnds() {
            switch (this) {
                case IN_FLIGHT:
                    return AVAILABLE;
                case IN_FLIGHT_SUCCEEDED:
                    return SUCCEEDED;
                case IN_FLIGHT_FAILED:
                    return FAILED;
                default:
                    return this;
            }
        }

        /**
         * @return this state with a verdict attached, preserving whether the record is in flight. Total, because a
         *         verdict may legitimately be recorded against a record that was never claimed - retry-delay
         *         arithmetic is built that way in tests, and the failure history it drives is independent of the
         *         claim.
         */
        ExecutionState withVerdict(boolean succeeded) {
            if (inFlight) {
                return succeeded ? IN_FLIGHT_SUCCEEDED : IN_FLIGHT_FAILED;
            }
            return succeeded ? SUCCEEDED : FAILED;
        }
    }

    /**
     * One occupancy of an {@link ExecutionState} - the state, plus the attempt it belongs to.
     * <p>
     * <b>Why the state alone is not enough to compare-and-set against.</b> {@link ExecutionState} values are enum
     * singletons, so a record that leaves {@link ExecutionState#FAILED} and comes all the way back to it is
     * {@code ==} to where it started: an ABA. A selector that read {@code FAILED}, found the retry delay passed,
     * and stalled would then compare-and-set successfully against a {@code FAILED} that is <em>a different
     * failure</em> - one whose retry deadline has been pushed out - and redeliver immediately, ignoring the new
     * delay. Reported by Codex on astubbs#335.
     * <p>
     * Every transition mints a new instance, so the {@link AtomicReference} compare - which is reference identity -
     * cannot match across an intervening cycle. That closes the whole ABA class in one place rather than
     * re-validating each derived term (the retry deadline today, whatever is added tomorrow) at every claim site.
     * The deadline is therefore <b>not</b> re-read after the claim: it does not need to be, because the claim
     * refuses any state the deadline could have been rewritten under.
     * <p>
     * {@link #sequence} carries no correctness weight - identity already does the work, so there is nothing to
     * wrap around - it is there so a log line or a test can say <em>which</em> attempt, not merely which state.
     */
    static final class Execution {

        private final ExecutionState state;

        private final long sequence;

        private Execution(ExecutionState state, long sequence) {
            this.state = state;
            this.sequence = sequence;
        }

        static Execution initial() {
            return new Execution(ExecutionState.AVAILABLE, 0);
        }

        ExecutionState state() {
            return state;
        }

        long sequence() {
            return sequence;
        }

        /**
         * @return a fresh occupancy of {@code to}, one attempt on from this one. Always a new instance, even when
         *         {@code to} equals the current state, because a same-state transition still publishes writes made
         *         under the claim (the retry deadline) that a stale observer must not claim across.
         */
        Execution transitionTo(ExecutionState to) {
            return new Execution(to, sequence + 1);
        }

        @Override
        public String toString() {
            return state + "#" + sequence;
        }
    }

    /**
     * A decision that this record was claimable, carrying the exact occupancy it was decided over.
     * <p>
     * <b>This type exists to make the claim's ordering unforgeable rather than conventional.</b> The claim has two
     * halves - a state half, which the compare-and-set re-validates, and a retry-delay half, which it cannot,
     * because the deadline is deliberately not part of the atomic. So the delay is checked exactly once, at
     * decision time, and {@link #actOnClaim(Claim)} has no way to check it again. Reaching the act without having
     * made the decision would therefore hand out a record whose backoff has not expired.
     * <p>
     * The constructor is private to {@link WorkContainer}, so the only way to obtain one is
     * {@link #decideClaim()}, which always evaluates the whole predicate. There is no caller discipline to
     * remember and none to get wrong - raised on the astubbs#335 review, where the seam was safe only because
     * the two call sites happened to be well behaved.
     */
    static final class Claim {

        private final Execution decidedOver;

        private Claim(Execution decidedOver) {
            this.decidedOver = decidedOver;
        }

        @Override
        public String toString() {
            return "Claim(" + decidedOver + ")";
        }
    }

    /**
     * Instance reference to otherwise static state, for access to the instance type parameters of WorkContainer as
     * static fields cannot access them.
     */
    @NonNull
    private final PCModule<K, V> module;

    /**
     * Assignment generation this record comes from. Used for fencing messages after partition loss, for work lingering
     * in the system of in flight.
     */
    @Getter
    private final long epoch;

    /**
     * Simple way to differentiate treatment based on type
     */
    @Getter
    @Setter
    // todo change to enum, remove setter - confluentinc#241
    private String workType;

    @Getter
    private final ConsumerRecord<K, V> cr;

    /**
     * How many times the user function has failed on this record.
     * <p>
     * Atomic for publication, not for mutual exclusion: only the holder of the claim writes it, but
     * {@link #getNumberOfFailedAttempts()} is public (through {@code RecordContext}) and
     * {@link #isDelayPassed()} reads it from any selector thread, so a plain field made the increment a
     * read-modify-write on shared state - which is what SpotBugs' {@code AT_NONATOMIC_OPERATIONS_ON_SHARED_VARIABLE}
     * names on astubbs#335.
     * <p>
     * <b>This does not make the (attempts, deadline) pair atomic, and it is not what makes reading them safe.</b>
     * That is {@code isClaimableFrom(Execution)} reading the state first: the state write is the release that
     * publishes both, so an observer that saw the state saw the pair the holder left behind. See that method.
     */
    private final AtomicInteger numberOfFailedAttempts = new AtomicInteger(0);

    @Getter
    private Optional<Instant> lastFailedAt = Optional.empty();

    @Getter
    private Optional<Instant> succeededAt = Optional.empty();

    /**
     * Initialised like its two siblings above: {@code Optional.empty()} until the first failure. It used to be left
     * {@code null}, so {@link bz.stub.parallelconsumer.RecordContext#getLastFailureReason()} returned null on a
     * record's first delivery and a caller chaining on the promised Optional threw NPE (astubbs#533).
     */
    @Getter
    private Optional<Throwable> lastFailureReason = Optional.empty();

    /**
     * Where this record is in its execution lifecycle: whether it is out at a worker, and what verdict it carries.
     * <p>
     * <b>One field, because two were the bug.</b> This used to be a plain {@code boolean inFlight} plus a separate
     * {@code Optional<Boolean> maybeUserFunctionSucceeded}: selection read both, and then claimed in a separate
     * step that re-validated neither. Under a single selector the gap is unreachable; give the engine two
     * concurrent selectors and a claim whose availability decision predated another worker's completion could
     * still win on an already-succeeded record - and the claim then cleared the verdict, erasing the term that
     * should have refused it. The record would be delivered, and its offset committed, twice. Diagnosis and the
     * state machine that closes it: the commit and PR that introduced {@link ExecutionState}, and
     * {@code docs/inflight/core-a-lost-claim-means-two-different-things.md}.
     * <p>
     * Atomic because the direct-pull engine (in development) lets every worker select work straight from the
     * shards, so the "is it free? then take it" pair has to be one indivisible step. Under the shipped engine only
     * the control loop selects work and a plain field would do; making it atomic for both keeps one code path, and
     * the cost is one uncontended compare-and-set per delivery.
     *
     * @see ExecutionState
     * @see #onQueueingForExecution()
     */
    private final AtomicReference<Execution> state = new AtomicReference<>(Execution.initial());

    /**
     * Whether this container currently holds the {@link ProcessingShard}'s claim on selection - i.e. whether it is
     * one of the containers currently counted in the shard's {@code workAwaitingSelectionCount}.
     * <p>
     * That count has to be adjusted by whichever site takes a container out of - or puts it back into - the
     * selection population, and those sites run on both the broker-poll and the controller threads. Deciding
     * "have I already counted this one?" from the container's observable state cannot work, however carefully the
     * read is fenced: the state at an instant records what the container <em>is</em>, never who took its claim. A
     * revoked record whose stale result has just been dropped, for instance, reads exactly like a record that was
     * never taken - {@link #isNotInFlight()} is true for both.
     * <p>
     * So the answer is held explicitly here and changed only by compare-and-set. The CAS outcome is the ownership
     * record: exactly one caller can win each transition, and that caller - and only that caller - moves the
     * shard's counter. No site infers, and no clamp is needed to absorb the sites that got it wrong.
     * <p>
     * There is no {@code @GuardedBy} to write for this field: the annotation holds a single lock expression, and
     * this fix is a compare-and-set rather than a lock, so there is no lock to name. That is the same reason this
     * tree's {@code AGENTS.md} gives for {@code volatile} - and what it asks for instead is met here: "the rule is
     * 'record the invariant you just established'", which this javadoc and {@link ProcessingShard}'s
     * {@code workAwaitingSelectionCount} do.
     *
     * @see ProcessingShard
     * @see ProcessingShard#includeInSelection
     * @see ProcessingShard#excludeFromSelection
     */
    private final AtomicBoolean selectionClaimed = new AtomicBoolean(false);

    /**
     * How many times this record has been handed to a worker. Incremented only by a WON claim, so a refused
     * claim leaves it untouched - which is one of the properties {@code WorkClaimStateMachineTest} pins.
     * <p>
     * Written only by the claim winner, read anywhere - and the increment happens <em>after</em> the claim's
     * compare-and-set, so that write publishes nothing. An earlier revision of this comment claimed it did; it
     * did not, which is the {@code AT_NONATOMIC_OPERATIONS_ON_SHARED_VARIABLE} SpotBugs reports here. The counter
     * carries its own publication instead.
     */
    private final AtomicLong deliveryCount = new AtomicLong(0);

    @Getter
    @Setter(AccessLevel.PUBLIC)
    private Future<List<?>> future;

    private Optional<Long> timeTakenAsWorkMs = Optional.empty();

    private Optional<Instant> retryDueAt = Optional.empty();

    /**
     * Why this record parked, or null when it is not parked - the state a {@link PCRetriableException#park} sets
     * (KTD14). A parked record is never due again on its own: it stays incomplete, holds no worker, and waits for
     * somebody to act on it.
     * <p>
     * <b>A state rather than an enormous retry delay</b>, because a delay is arithmetic and arithmetic degrades: a
     * duration large enough that {@code failedAt + it} leaves {@link Instant}'s range is caught in
     * {@link #computeRetryDueAt} and replaced with the default, so "never" silently becomes a one-second hot retry
     * against whatever was already failing. Nothing can do that to a field that is either set or not.
     * <p>
     * Written by the holder of the claim inside {@link #updateFailureHistory}, beside the failure history.
     * <p>
     * <b>CLEARED SUSPICION, 2026-09-10: a plain field read from three threads.</b> The suspicion is the obvious
     * one - a worker writes this and the controller and a user's own thread read it, with no {@code volatile} and
     * no lock. It is sound on all three paths, and the argument is a <em>different</em> one on each, which is why
     * naming only the first was not enough:
     * <ul>
     *   <li><b>worker to controller</b> goes through the work mailbox, a {@link java.util.concurrent.BlockingQueue},
     *       which carries the happens-before;</li>
     *   <li><b>worker to the selection path</b> goes through {@code state}'s volatile write in
     *       {@link #recordVerdict}, and {@code isClaimableFrom} reads the state first;</li>
     *   <li><b>controller to whoever reads the parked VIEW</b> - the widest reader, and the one the previous
     *       version of this javadoc did not cover - goes through the retry queue's write lock: the controller adds
     *       the container under it in {@code ShardManager.onFailure}, and
     *       {@link ShardManager#getParkedWorkContainers(boolean)} walks the queue holding the matching read
     *       lock.</li>
     * </ul>
     * <b>What would reopen it:</b> a reader of this field that reaches a container by some route other than those
     * three - a second parked store, a direct handle from the facade to a container, a scan of the shard maps -
     * and nothing would go red if one appeared, because no gate can see which edge a read arrived by. Per this
     * package's {@code AGENTS.md} no {@code @GuardedBy} is owed or even writable here: the queue's guard is a
     * {@link java.util.concurrent.locks.ReadWriteLock}, on which the check is silently inert.
     */
    private String parkedReason;

    private Comparator<WorkContainer<?, ?>> comparator = Comparator
            .comparing((WorkContainer<?, ?> workContainer) -> {
                // TopicPartition does not implement comparable
                TopicPartition tp = workContainer.getTopicPartition();
                return tp.topic() + tp.partition();
            })
            .thenComparing(WorkContainer::offset);

    public WorkContainer(long epoch, ConsumerRecord<K, V> cr, @NonNull PCModule<K, V> module, @NonNull String workType) {
        this.epoch = epoch;
        this.cr = cr;
        this.workType = workType;
        this.module = module;
    }

    public WorkContainer(long epoch, ConsumerRecord<K, V> cr, PCModule<K, V> module) {
        this(epoch, cr, module, DEFAULT_TYPE);
    }

    /**
     * This delivery has been handed back to the controller: the record leaves flight, keeping whatever verdict it
     * came back with, and releases its shard's in-flight charge.
     * <p>
     * A no-op when the record is not in flight. That is not a legal transition, but it has always been silently
     * idempotent here and the callers rely on it - {@link WorkManager#handleFutureResult} reaches this from the
     * revoked-partition branch, which does not know how far the delivery got.
     */
    public void endFlight() {
        Execution before = state.getAndUpdate(WorkContainer::endFlightOf);
        if (before.state().isInFlight()) {
            log.trace("Ending flight {}", this);
        } else {
            log.trace("Flight already ended, nothing to release {}", this);
        }
    }

    /**
     * The transition {@link #endFlight()} applies, as a function of the state it observes - which is what makes
     * that call <b>terminate</b>.
     * <p>
     * {@link AtomicReference#getAndUpdate} retries only when another thread wrote in between, and it re-applies
     * <em>this</em> function to whatever it now finds. So the terminal condition is a property of the function
     * rather than of a counter: it is <b>total</b> (defined on all six states) and <b>a fixed point on its own
     * output</b> - no state it produces is in flight, so the next round would return the argument unchanged.
     * A caller therefore cannot be made to go round more than once by any transition another thread can perform;
     * a stall would need an unbounded supply of <em>new</em> flights, and only a won claim starts one, which
     * cannot happen while the record is in flight.
     * <p>
     * That is the whole argument, and it is why this is not a {@code while (true)} loop with the reasoning left
     * to the reader (astubbs#335 review).
     */
    private static Execution endFlightOf(Execution observed) {
        if (!observed.state().isInFlight()) {
            // not a transition: leave the identity alone, so a concurrent claim is not invalidated for nothing
            return observed;
        }
        return observed.transitionTo(observed.state().afterFlightEnds());
    }

    public boolean isDelayPassed() {
        if (isParked()) {
            // Read FIRST, and it is not an optimisation: a parked record has no deadline, and no arithmetic over
            // the sentinel that stands in for one may be allowed to decide whether the record is due.
            return false;
        }
        if (!hasRetryDeadline()) {
            // no hand-back has ever written this record a deadline, so there is no artificial delay to wait out
            return true;
        }
        Duration delay = getDelayUntilRetryDue();
        boolean negative = delay.isNegative() || delay.isZero(); // for debug
        return negative;
    }

    /**
     * How far away this record's deadline is - a <b>reporting</b> figure, used to decide how long the controller may
     * block ({@code getTimeToBlockFor}) and nothing else.
     * <p>
     * <b>Ask {@link #isParked()} first.</b> A parked record has no due time at all, so there is no honest duration
     * to answer with: what comes back is the distance to {@link Instant#MAX}, which is a valid {@link Duration} and
     * far too large for {@link Duration#toMillis()}. Callers that were reaching for a "very far away" number are
     * asking the wrong question - {@code ShardManager.getLowestRetryTime()} skips parked records for exactly that
     * reason, and so does the slow-work scan.
     *
     * @return time until it should be retried
     */
    public Duration getDelayUntilRetryDue() {
        Instant now = module.clock().instant();
        Temporal nextAttemptAt = getRetryDueAt();
        return Duration.between(now, nextAttemptAt);
    }

    /**
     * Whether this record's partition has been revoked since it was handed out - so a worker still holding it is
     * working on a record that now belongs to somebody else, and anything it reports about the record is a report
     * about a record this instance no longer owns.
     * <p>
     * The engine already asks this when the record comes back ({@code WorkManager.handleFutureResult}); this is the
     * same question, asked from the worker before it reports.
     */
    public boolean isStale() {
        return module.workManager().checkIfWorkIsStale(this);
    }

    /**
     * @return whether this record is <em>parked</em>: never due again on its own, holding no worker, still
     * incomplete in the offset map, and carrying a reason an operator can act on
     */
    public boolean isParked() {
        return parkedReason != null;
    }

    /**
     * @return why this record parked, or null when it is not parked
     */
    public String getParkedReason() {
        return parkedReason;
    }

    /**
     * @return The point in time at which the record should ideally be retried.
     */
    public Instant getRetryDueAt() {
        return retryDueAt.orElse(Instant.MIN); // use a constant for stable comparison
    }

    /**
     * Whether a hand-back has ever written this record a retry deadline - which is the honest form of "does this
     * record have an artificial delay at all", and the question {@link #isDelayPassed()} asks before doing any
     * arithmetic.
     * <p>
     * <b>Not the attempt count.</b> Those two used to be the same question and are not: a
     * {@link PCRetriableException#notAnAttempt()} hand-back suppresses the counter and still writes a deadline, so
     * a record whose FIRST delivery was withheld with {@code retryAfter(30s).notAnAttempt()} has a deadline while
     * {@code hasPreviouslyFailed()} is still false - and reading the count made the 30 seconds vanish, retrying at
     * control-loop frequency against whatever the function was backing off from.
     * <p>
     * It is also the honest answer to "could this container be in the retry queue", because
     * {@code ShardManager.onFailure} adds every hand-back to it regardless of whether the hand-back counted -
     * see {@link ProcessingShard#getWorkIfAvailable}.
     *
     * @return true once any hand-back has set a deadline; it is never unset again
     */
    public boolean hasRetryDeadline() {
        return retryDueAt.isPresent();
    }

    /**
     * @return the delay between retries e.g. retry after 1 second
     */
    /**
     * When this record next becomes eligible, defended against every shape a user's provider can hand back.
     * <p>
     * Guarding only the provider that <em>throws</em> was not enough, and the gap was worse than the hole it
     * left: a provider returning {@code null}, a negative {@code Duration}, or one large enough to overflow
     * {@link Instant#plus} throws <b>after</b> that guard, from the arithmetic here. The caller's own guards then
     * catch it and the container survives - but {@code retryDueAt} is left unset, and unset reads as
     * {@link Instant#MIN}, which means "due now". The record is retried immediately, forever, with no backoff and
     * no warning: a hot loop against whatever the user was trying to back off from.
     */
    private Instant computeRetryDueAt(Instant failedAt, PCRetriableException handback) {
        if (handback != null && handback.isParked()) {
            // Parked. The deadline is only what orders the retry queue; isParked() is what decides due-ness.
            if (handback.getRetryAfter() != null && log.isDebugEnabled()) {
                // Said out loud, because the fluent API invites the combination and the loss is otherwise silent.
                // DEBUG rather than WARN: the precedence is documented on both methods, so a caller who asked for
                // both gets what the contract says, and a hand-back runs at full processing rate during an outage.
                log.debug("A hand-back asked both to park ({}) and to retry after {} - the park wins, so the delay "
                                + "is discarded: a park is never due again, which no deadline can express. Ask for "
                                + "one or the other. Record: {}",
                        handback.getParkReason(), handback.getRetryAfter(), this);
            }
            return Instant.MAX;
        }
        Duration carried = handback == null ? null : handback.getRetryAfter();
        // The carried delay is read BEFORE the provider, and only a throw that carried nothing consults it - so a
        // classic user's retryDelayProvider still decides every failure that says nothing (KTD14).
        Duration delay = carried != null ? carried : getRetryDelayConfig(); // never throws
        try {
            return failedAt.plus(delay);
        } catch (RuntimeException notRepresentable) {
            // a Duration large enough that failedAt + it falls outside Instant's range
            if (carried != null) {
                log.warn("A thrown {} asked to retry after {}, which cannot be applied to the time of the failure - "
                                + "falling back to defaultMessageRetryDelay ({}). Park a record instead of asking "
                                + "for a delay this large. Record: {}", handback.getClass().getSimpleName(), carried,
                        module.options().getDefaultMessageRetryDelay(), this, notRepresentable);
            } else {
                warnBrokenRetryDelayProvider("returned a delay that cannot be applied (" + delay + ")",
                        notRepresentable);
            }
            return failedAt.plus(module.options().getDefaultMessageRetryDelay());
        }
    }

    public Duration getRetryDelayConfig() {
        var options = module.options();
        var retryDelayProvider = options.getRetryDelayProvider();
        if (retryDelayProvider == null) {
            return options.getDefaultMessageRetryDelay();
        }
        try {
            Duration theirs = retryDelayProvider.apply(new RecordContext<>(this));
            if (theirs == null) {
                warnBrokenRetryDelayProvider("returned null", null);
                return options.getDefaultMessageRetryDelay();
            }
            if (theirs.isNegative()) {
                // would make the record due before it failed - same hot-retry outcome as an unset retryDueAt
                warnBrokenRetryDelayProvider("returned a negative delay (" + theirs + ")", null);
                return options.getDefaultMessageRetryDelay();
            }
            return theirs;
        } catch (Throwable theirProviderThrew) {
            warnBrokenRetryDelayProvider("threw", theirProviderThrew);
            return options.getDefaultMessageRetryDelay();
        }
    }

    /**
     * One message for every way a {@code retryDelayProvider} can be broken, because they all cost the same thing.
     * <p>
     * The provider runs in the MIDDLE of this container's failure bookkeeping - via {@code updateFailureHistory},
     * from {@link #onUserFunctionFailure}. Whatever it does wrong, PC falls back to the configured default so the
     * transition stays total and the record keeps moving; what the user loses is the backoff they asked for.
     * <p>
     * <b>Rate limited</b>, because this is a CODING error rather than a transient: a provider broken once is
     * almost certainly broken every time, and this runs per failed record per attempt - so an unlimited warning
     * turns one bad lambda into thousands of identical lines, burying the message that explains them.
     *
     * @param whatItDid  the shape of the breakage, completing "Your retryDelayProvider ..."
     * @param theirs     the throwable if it threw, otherwise null - it returned something unusable instead
     */
    private void warnBrokenRetryDelayProvider(String whatItDid, Throwable theirs) {
        var options = module.options();
        var limiter = module.brokenRetryDelayProviderWarnLimiter();
        limiter.performIfNotLimited(() ->
                ThrowableUtils.logWithoutEscaping(theirs, () ->
                        log.warn("Your retryDelayProvider {} - falling back to defaultMessageRetryDelay ({}) while " +
                                        "it keeps happening. Records are unaffected and still retried, but your " +
                                        "intended backoff is NOT being applied, so a struggling downstream will be " +
                                        "retried harder than you configured. Fix the provider. This warning is rate " +
                                        "limited to once per {}. First seen on {}.{}",
                                whatItDid, options.getDefaultMessageRetryDelay(), limiter.getRate(), this,
                                theirs == null ? "" : " Cause: " + ThrowableUtils.describeWithRootCause(theirs),
                                theirs)));
    }

    /**
     * Orders by topic, partition and offset - <b>not consistent with equals, which is identity</b>. See the class
     * javadoc: the inconsistency is deliberate, and no {@link java.util.SortedSet} or {@link java.util.SortedMap}
     * holds a raw container, which is the only place the JDK requires the two to agree.
     * <p>
     * There is deliberately no {@code equals}/{@code hashCode} pair below this any more. Reintroducing one keyed on
     * coordinates re-opens astubbs/parallel-consumer#468 - a compare-and-remove could no longer say which of two
     * containers at one offset it meant - and
     * {@code ShardStaleSweepReplacementEvictionTest.twoContainersAtOneOffsetMustNotBeInterchangeable} is the tripwire
     * that goes red if it comes back.
     */
    @Override
    public int compareTo(WorkContainer o) {
        return comparator.compare(this, o);
    }

    public boolean isNotInFlight() {
        return !isInFlight();
    }

    public boolean isInFlight() {
        return state.get().state().isInFlight();
    }

    /**
     * Take the owning shard's claim on selection.
     *
     * @return true if <em>this</em> call took the claim, false if the container already held it
     * @see #selectionClaimed
     */
    boolean claimSelection() {
        return selectionClaimed.compareAndSet(false, true);
    }

    /**
     * Give back the owning shard's claim on selection.
     *
     * @return true if <em>this</em> call gave the claim back, false if the container was not holding it
     * @see #selectionClaimed
     */
    boolean releaseSelection() {
        return selectionClaimed.compareAndSet(true, false);
    }

    /**
     * @return true if this container currently holds a claim on selection - i.e. is counted in its shard's
     *         work-awaiting-selection count
     * @see #selectionClaimed
     */
    boolean isSelectionClaimed() {
        return selectionClaimed.get();
    }

    /**
     * @return where this record currently is in its lifecycle
     */
    public ExecutionState getExecutionState() {
        return state.get().state();
    }

    /**
     * @return the current occupancy, state and attempt together - what a selector's claim decision is made over.
     *         Package-private: {@link Execution} is an implementation detail of the atomic, and the only callers
     *         that need it are {@link #decideClaim()} and the test that pins the mint-a-fresh-one property.
     */
    Execution observeExecution() {
        return state.get();
    }

    /**
     * Claims this record for execution. <b>One compare-and-set: the check IS the act.</b>
     * <p>
     * The whole decision - not in flight, no success verdict, retry delay passed - is evaluated against a single
     * observed {@link Execution}, and the claim then compares against <em>that exact observation</em> - not
     * against its state, which is an enum singleton a record can return to. Anything that moved the record in
     * between makes the compare fail, so there is no window in which a decision can outlive the facts it was
     * made on, and no ABA in which it appears not to have moved at all. That window is what could let an
     * already-completed record be claimed and delivered a second time, and it is why callers must NOT pre-filter
     * with {@link #isAvailableToTakeAsWork()} and then call this: the two-step form is the defect, restated.
     * <p>
     * A won claim starts a new delivery, and the new delivery carries no verdict - not because anything is
     * cleared, but because {@link ExecutionState#IN_FLIGHT} has none.
     *
     * @return {@code true} if this caller won the claim; {@code false} if the record was not claimable, or another
     *         caller moved it first, in which case this caller must not process it. Never expected under the
     *         shipped engine, where the control loop is the only selector; an engine with concurrent selectors
     *         (the direct-pull engine, in development) loses claims routinely and relies on the refusal.
     */
    public boolean onQueueingForExecution() {
        return decideClaim().map(this::actOnClaim).orElse(false);
    }

    /**
     * The decision half of the claim: evaluate the whole predicate - state and retry delay - over one observed
     * occupancy, and hand back a {@link Claim} that is the only key to {@link #actOnClaim(Claim)}.
     *
     * @return the decision, or empty when the record was not claimable at the moment of asking
     */
    Optional<Claim> decideClaim() {
        Execution observed = state.get();
        if (!isClaimableFrom(observed)) {
            log.trace("Not claimable from {}: {}", observed, this);
            return Optional.empty();
        }
        return of(new Claim(observed));
    }

    /**
     * The act half of the claim - <b>the seam that makes the interleaving testable without threads</b> (see
     * {@code WorkClaimStateMachineTest}).
     * <p>
     * At runtime the gap between the decision and this call is a handful of instructions; a descheduled selector
     * can widen it to anything, and what happens inside it is the ABA this method exists to refuse - the record
     * cycling away and back to a state that is {@code ==} to what the decision saw, with the retry deadline the
     * decision checked rewritten under it (astubbs#335, reported by Codex).
     * <p>
     * <b>Splitting the act out is safe here in a way the defect's own two-step form was not</b>, and the
     * difference is the whole point of {@link Execution}: the decision is a <em>value</em>, and this compares
     * against that exact value, so a stale decision is refused rather than obeyed. The old form threw its
     * observation away and re-read nothing, so a stale decision won.
     *
     * @param decision a claim decision, which only {@link #decideClaim()} can mint
     */
    boolean actOnClaim(Claim decision) {
        Execution decidedOver = decision.decidedOver;
        // Compares the exact occupancy, not merely its state, so a record that cycled away and back to the same
        // state since the decision refuses this claim rather than honouring a decision made against a superseded
        // attempt - and with it, against a retry deadline that has since been renewed. See Execution.
        if (!state.compareAndSet(decidedOver, decidedOver.transitionTo(ExecutionState.IN_FLIGHT))) {
            log.trace("Lost the race to claim {}", this);
            return false;
        }
        log.trace("Queueing for execution: {}", this);
        deliveryCount.incrementAndGet();
        timeTakenAsWorkMs = of(System.currentTimeMillis());
        return true;
    }

    /**
     * The claim decision, over one observed occupancy. Read the state FIRST and the delay second: the state read
     * is the volatile one, so its acquire semantics make the failure count and retry deadline written by the
     * previous holder visible together, as the pair that holder left behind. Doing it the other way round would
     * open a second, independent hole - a half-written pair reads as "never failed, so no delay", which is an
     * immediate retry.
     * <p>
     * The deadline is a derived term, not part of the atomic; what stops a claim from acting on a <em>stale</em>
     * one is that {@link #onQueueingForExecution()} compares against the exact {@link Execution} this was
     * evaluated over, and anything that could rewrite the deadline transitions the record. See {@link Execution}.
     */
    private boolean isClaimableFrom(Execution observed) {
        return observed.state().isClaimable() && isDelayPassed();
    }

    public TopicPartition getTopicPartition() {
        return toTopicPartition(getCr());
    }

    public void onUserFunctionSuccess() {
        this.succeededAt = of(module.clock().instant());
        recordVerdict(true);
    }

    public void onUserFunctionFailure(Throwable cause) {
        log.trace("Failing {}", this);

        try {
            updateFailureHistory(cause);
        } finally {
            // In a finally so the transition is TOTAL - not because one specific line above was found to throw,
            // but because this method must never leave the container half transitioned. The verdict is what ends
            // the record's in-flight state, so a container that misses it is never retried, never released and
            // never redelivered: a permanent stall, and a silent one. Guarding the individual known hazards
            // instead was tried and is not enough - computeRetryDueAt closes both of today's (a retryDelayProvider
            // that throws, and one that returns a Duration Instant.plus cannot represent), but enumerating them
            // means being right about every future line added above. This does not.
            //
            // It does NOT weaken recordVerdict's ordering contract: the history is still written first on every
            // path that completes, so the state write still publishes it. What changes is only the throwing path,
            // where the choice is between publishing FAILED beside a retry deadline from the previous attempt -
            // one skipped backoff, and the record still makes progress - and not publishing at all, which strands
            // the record and blocks its shard for the life of the process. The stall is strictly worse, and it is
            // the defect class this whole change exists to close.
            recordVerdict(false);
        }
    }

    /**
     * Attaches the user function's verdict to the current state, without ending the flight - the worker that ran
     * the function still holds the record until the controller takes it back through
     * {@link WorkManager#handleFutureResult}.
     * <p>
     * The failure history behind {@link #getDelayUntilRetryDue()} is written before this, so the state write is
     * what publishes it: a thread that observes {@link ExecutionState#FAILED} has, by the same happens-before
     * edge, observed the retry deadline that goes with it.
     */
    private void recordVerdict(boolean succeeded) {
        // TERMINATION, and it is NOT endFlightOf()'s argument - that one rests on a literal no-op return, and
        // this function has none: transitionTo() always mints a fresh occupancy, even where withVerdict() maps a
        // state to itself. What bounds this loop instead is the supply of competing writers. Only two threads can
        // write while a record is in flight - the worker recording its one verdict, and the controller ending the
        // flight - and neither can be made to repeat, because a third write would need a new claim and no claim
        // can be won from an in-flight state. So a caller is retried at most once per competitor. Raised on the
        // astubbs#335 review, where this comment claimed endFlightOf()'s argument and the two are not the same.
        state.updateAndGet(observed -> observed.transitionTo(observed.state().withVerdict(succeeded)));
    }

    /**
     * The failure history, plus whatever the throw itself said about the hand-back (KTD14).
     * <p>
     * The three facts a {@link PCRetriableException} can carry are read here, on the failure path and <b>before</b>
     * the configured {@code retryDelayProvider} is consulted, so a throw that carries none of them behaves exactly
     * as it always has: one more failed attempt, due after the configured delay, not parked.
     */
    private void updateFailureHistory(Throwable cause) {
        PCRetriableException handback = PCRetriableException.handbackIn(cause);
        if (handback == null || handback.countsAsAttempt()) {
            numberOfFailedAttempts.incrementAndGet();
        }
        lastFailedAt = of(Instant.now(module.clock()));
        lastFailureReason = Optional.ofNullable(cause);
        // Assigned rather than only set, so a resumed record that fails again for an ordinary reason stops being
        // parked instead of keeping a stale reason nobody wrote.
        parkedReason = handback == null ? null : handback.getParkReason();
        retryDueAt = of(computeRetryDueAt(lastFailedAt.get(), handback));
    }

    /**
     * The user function's verdict on the current delivery, or empty if it has not reported yet.
     * <p>
     * Derived from {@link #getExecutionState()} rather than stored beside it. Keeping it as its own field is what
     * made a claim able to contradict it.
     */
    public Optional<Boolean> getMaybeUserFunctionSucceeded() {
        return state.get().state().getVerdict();
    }

    public boolean isUserFunctionComplete() {
        return this.getMaybeUserFunctionSucceeded().isPresent();
    }

    public boolean isUserFunctionSucceeded() {
        Optional<Boolean> userFunctionSucceeded = this.getMaybeUserFunctionSucceeded();
        return userFunctionSucceeded.orElse(false);
    }

    @Override
    public String toString() {
        return "WorkContainer(tp:" + toTopicPartition(cr) + ":o:" + cr.offset() + ":k:" + cr.key() + ")";
    }

    public Duration getTimeInFlight() {
        if (!timeTakenAsWorkMs.isPresent()) {
            return Duration.ZERO;
        }
        long millis = System.currentTimeMillis() - timeTakenAsWorkMs.get();
        return Duration.ofMillis(millis);
    }

    public long offset() {
        return getCr().offset();
    }

    public boolean hasPreviouslyFailed() {
        return getNumberOfFailedAttempts() > 0;
    }

    /**
     * @return how many times the user function has failed on this record. Hand-written rather than a Lombok
     *         {@code @Getter} because the field is an {@link AtomicInteger} and this is public API, reached from
     *         a user's retry-delay function through {@code RecordContext}: the accessor's {@code int} is the
     *         contract, the field's type is not.
     */
    public int getNumberOfFailedAttempts() {
        return numberOfFailedAttempts.get();
    }

    /**
     * @return how many times this record has been handed to a worker. Hand-written for the same reason as
     *         {@link #getNumberOfFailedAttempts()}.
     */
    public long getDeliveryCount() {
        return deliveryCount.get();
    }

    /**
     * Whether a claim would be accepted <em>at the instant this is asked</em> - the record is not in flight, has no
     * success verdict, and its retry delay has passed.
     * <p>
     * <b>Answering true here does not reserve anything, and callers that intend to take the record must NOT use
     * this as a pre-filter.</b> Call {@link #onQueueingForExecution()} directly: it evaluates exactly this
     * predicate and claims from the state it evaluated, in one step. Testing here and claiming afterwards is
     * precisely the check-then-act that delivered records twice. This survives for the callers that only want to
     * know - metrics, diagnostics, and tests.
     * <p>
     * Checking that there's no back pressure for the partition it belongs to is covered by
     * {@link PartitionStateManager#isAllowedMoreRecords(WorkContainer)}.
     */
    public boolean isAvailableToTakeAsWork() {
        return isClaimableFrom(state.get());
    }
}
