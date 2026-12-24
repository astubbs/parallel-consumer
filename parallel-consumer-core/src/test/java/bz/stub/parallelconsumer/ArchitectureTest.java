package bz.stub.parallelconsumer;

/*-
 * Copyright (C) 2026 Antony Stubbs and contributors
 */

import com.tngtech.archunit.core.domain.JavaField;
import com.tngtech.archunit.core.importer.ImportOption;
import com.tngtech.archunit.junit.AnalyzeClasses;
import com.tngtech.archunit.junit.ArchTest;
import com.tngtech.archunit.lang.ArchCondition;
import com.tngtech.archunit.base.DescribedPredicate;
import com.tngtech.archunit.core.domain.JavaCodeUnit;
import com.tngtech.archunit.core.domain.JavaMethod;
import com.tngtech.archunit.core.domain.JavaMethodCall;
import com.tngtech.archunit.core.domain.JavaMethodReference;
import com.tngtech.archunit.core.domain.JavaModifier;
import com.tngtech.archunit.lang.ArchRule;

import java.util.ArrayDeque;
import java.util.Deque;
import com.tngtech.archunit.lang.ConditionEvents;
import com.tngtech.archunit.lang.SimpleConditionEvent;
import bz.stub.parallelconsumer.internal.ConsumerManager;
import bz.stub.parallelconsumer.internal.PCModule;
import bz.stub.parallelconsumer.state.ControllerThreadOnly;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.KafkaConsumer;

import java.util.Arrays;
import java.util.HashSet;
import java.util.Optional;
import java.util.Set;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.fields;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.methods;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;

/**
 * ArchUnit rules enforcing the architecture of the Parallel Consumer.
 * <p>
 * These rules prevent regressions in thread-safety and encapsulation.
 * See <a href="https://github.com/confluentinc/parallel-consumer/issues/857">#857</a>.
 */
@AnalyzeClasses(
        packages = "bz.stub.parallelconsumer",
        importOptions = ImportOption.DoNotIncludeTests.class
)
class ArchitectureTest {

    // Classes allowed to hold a Consumer<K,V> field. Use getName() to avoid hardcoded strings.
    // ThreadConfinedConsumer is package-private so we reference it by name.
    private static final Set<String> ALLOWED_CONSUMER_HOLDERS = new HashSet<>(Arrays.asList(
            ConsumerManager.class.getName(),
            "bz.stub.parallelconsumer.internal.ThreadConfinedConsumer",
            ParallelConsumerOptions.class.getName(),
            // Lombok @Builder generates this inner class which also holds the consumer field
            ParallelConsumerOptions.class.getName() + "$ParallelConsumerOptionsBuilder",
            // The composition root, added deliberately with astubbs#504 rather than excluded. Until PC could build
            // its own consumer, the only instance in existence was the caller's and ParallelConsumerOptions was the
            // only place it lived; PCModule.consumer() simply forwarded that field. With ParallelConsumerOptions
            // .consumerConfig, PC constructs the consumer itself, and the constructed instance has to live
            // somewhere for the lifetime of the module - it is memoised so that ConsumerManager, the start-up
            // checks and the offset codec all address one client rather than each building their own.
            //
            // This does NOT widen what the rule protects. The invariant is that no engine class caches a raw
            // consumer and calls it directly, bypassing thread confinement; PCModule is the DI module that
            // constructs collaborators, not one of them, and every engine access still goes through
            // ConsumerManager. Note the producer side avoids this entry only because PCModule wraps its built
            // producer immediately (it holds a ProducerWrapper, never a Producer) - the consumer has no equivalent
            // wrapper it can hold, because the raw instance is what ThreadConfinedConsumer is handed and what the
            // auto-commit and subscription checks must inspect.
            PCModule.class.getName()
    ));

    /**
     * Only the designated wrapper/options classes may hold a Consumer or KafkaConsumer field.
     * This prevents accidental raw consumer access that bypasses the thread-confinement wrapper.
     */
    @ArchTest
    static final ArchRule noRawConsumerFieldsOutsideWrappers =
            fields()
                    .that().haveRawType(Consumer.class)
                    .or().haveRawType(KafkaConsumer.class)
                    .should(beInAllowedClasses(ALLOWED_CONSUMER_HOLDERS))
                    .as("Only " + ALLOWED_CONSUMER_HOLDERS + " may hold a Consumer<K,V> field. " +
                            "All other consumer access must go through ConsumerManager. See confluentinc#857.");

    /**
     * Only ProducerWrapper should hold a raw Producer field.
     * ProducerManager holds ProducerWrapper, not raw Producer.
     */
    @ArchTest
    static final ArchRule noRawProducerFieldsOutsideWrapper =
            fields()
                    .that().haveRawType("org.apache.kafka.clients.producer.Producer")
                    .or().haveRawType("org.apache.kafka.clients.producer.KafkaProducer")
                    .should(beInAllowedClasses(new HashSet<>(Arrays.asList(
                            "bz.stub.parallelconsumer.internal.ProducerWrapper",
                            ParallelConsumerOptions.class.getName(),
                            ParallelConsumerOptions.class.getName() + "$ParallelConsumerOptionsBuilder"
                    ))))
                    .as("Only ProducerWrapper and ParallelConsumerOptions may hold a Producer<K,V> field. " +
                            "All other producer access must go through ProducerWrapper/ProducerManager.");

    /**
     * Main code must not reach into Kafka's {@code common.utils} package, which is not Kafka public API - with one
     * exemption, {@link org.apache.kafka.common.utils.Time}, which PC's clock plumbing takes from Kafka.
     * <p>
     * astubbs#539: Kafka 4.4.0 moved {@code CloseableIterator} and {@code ByteBufferInputStream} from there into
     * {@code common.utils.internals}, and a PC jar built against 3.9 died with {@link NoClassDefFoundError} on its
     * first control-loop pass. The {@code compat: kafka 4.x} lane compiles against 4.4 but is non-blocking, so this
     * rule is the guard that fails a build - and it fails in the unit suite, without a second Kafka version on hand.
     * Adding to the exemption is a decision to take on that risk, not a way to pass.
     * <p>
     * The prefix match is deliberate: it also covers {@code common.utils.internals}, where those classes went.
     */
    @ArchTest
    static final ArchRule noDependencyOnKafkaInternalUtils =
            noClasses()
                    .should().dependOnClassesThat(
                            DescribedPredicate.describe("are in Kafka's non-public org.apache.kafka.common.utils package "
                                            + "(other than Time)",
                                    javaClass -> javaClass.getPackageName().startsWith("org.apache.kafka.common.utils")
                                            && !javaClass.getName().equals("org.apache.kafka.common.utils.Time")))
                    .as("Main code must not depend on Kafka's org.apache.kafka.common.utils classes (other than Time) " +
                            "- they are not public API and move between Kafka releases. See astubbs#539.");

    // Future: add rule that ConsumerManager is only constructed by PCModule.
    // Requires DescribedPredicate API which is verbose — defer for now.


    /**
     * Nothing reachable from a Kafka rebalance callback may block.
     *
     * <p>A rebalance callback runs on the poll thread <em>inside</em> {@code consumer.poll()}, and the
     * whole consumer group waits while it runs - overrunning {@code max.poll.interval.ms} evicts the
     * member. So it is a hot, group-blocking context by definition, and anything it cannot get
     * immediately it must decline rather than wait for.
     *
     * <p><b>This rule exists because the same seam has produced two deadlocks between the same two
     * threads.</b> confluentinc#548 (2023) and confluentinc#857 both came from a rebalance callback
     * waiting on something the control thread held. Each was fixed by hand and the invariant was
     * written down; a rule fires on its own. See
     * {@code docs/solutions/architecture-patterns/two-threads-one-consumer-why-the-commit-seam-keeps-deadlocking.md}.
     *
     * <p><b>The exemption list is the known-open debt, not a way to pass.</b> Each entry is a real
     * violation with an owner; adding to it should feel like taking on a defect, because it is.
     *
     * <p><b>WHAT THIS RULE CANNOT SEE, and it is not a detail.</b> ArchUnit matches ACCESSES - a call, a
     * reference, a field read. A {@code synchronized} block compiles to a {@code MONITORENTER} instruction,
     * which is none of those, so <b>no {@code synchronized} block is visible to this rule at any depth</b>. The
     * consequence is worth stating without softening: <b>this rule would NOT have caught
     * confluentinc#857</b>, whose defect was {@code synchronized (commitCommand)} inside
     * {@code onPartitionsRevoked}. It fires today only because the remaining violation happens to
     * use {@code Thread.sleep}. A green run therefore means "reaches none of the calls named in
     * {@link #BLOCKING_CALLS} and no method the codebase itself declares as waiting", never "nothing here
     * blocks" - and reading it as the latter is
     * exactly the false green this rule exists to prevent elsewhere.
     *
     * <p><b>Since 2026-09-07 this rule enforces a CODEBASE-DECLARED contract as well as the JDK deny list.</b>
     * A reach into a method annotated {@link ControllerThreadOnly} is reported exactly as a deny-listed call
     * is - same {@code root => target} exemption key, same message shape, calls and method references alike.
     * The deny list can only name waits it recognises by JDK signature, and that is a narrower question than
     * the rule asks. A {@code tryLock()}-based sibling of {@code RetryQueue.remove} would take the SAME lock and
     * be correctly absent from the list, so once both live on one class no entry in it can tell a waiting
     * acquire from a declining one - only the method's own declared contract can.
     * astubbs/parallel-consumer#431 is the change that creates that pair, and this half of the rule is what
     * keeps it honest afterwards. {@code RebalanceCallbackRuleControlTest} holds the standing proof, on a
     * fixture whose annotated method waits for nothing at all - a field write - so nothing in
     * {@link #BLOCKING_CALLS} can match it and the annotation check is the only thing that can report it.
     *
     * <p><b>A METHOD REFERENCE is not a method call either - walked since 2026-09-03, and it cost a path
     * before it was.</b> ArchUnit models {@code retryQueue::remove} as a method REFERENCE, which
     * {@code getMethodCallsFromSelf()} does not return, so a walk built on that accessor alone never followed
     * one. {@code ShardManager.removeStaleContainers} reached {@code RetryQueue.remove}'s write lock exactly
     * that way, from {@code onPartitionsAssigned} as well as from the revoke and lost callbacks, and this rule
     * reported none of it: measured on 2026-09-02, with every exemption deleted the unfixed tree reported six
     * violations, all through the one DIRECT call and nothing at all on {@code onPartitionsAssigned}, while
     * rewriting that reference as a lambda over a direct call took the same tree to nine.
     * {@code notReachBlockingCalls()} now follows {@code getMethodReferencesFromSelf()} beside the calls;
     * re-measured on 2026-09-03, restoring {@code .map(retryQueue::remove)} takes this rule from green to a
     * report naming all three callbacks. {@code RebalanceCallbackRuleControlTest} is the standing proof of
     * that, so the hop cannot be dropped again without something going red.
     *
     * <p><b>The general lesson survives the fix, because the next blind spot will not be this one:</b> an
     * exemption list that looks complete is evidence about what the walk can see, never about what the
     * callback reaches.
     *
     * <p>Two narrower limits follow from the same mechanism. Synchronized <em>methods</em> ARE
     * detectable, because the modifier survives into the class file, and this rule now flags them -
     * so the blind spot is blocks specifically, not monitors in general. And the walk
     * follows statically resolvable accesses only, so a monitor or a wait behind dynamic dispatch through
     * an interface - a user-supplied {@code ConsumerRebalanceListener}, for instance - is out of reach
     * whatever the deny list says.
     *
     * <p><b>And what walking references cannot tell you is WHEN the reference runs.</b> A reference passed to
     * a stream stage is invoked on this thread before the statement finishes; one handed to a metrics registry
     * or an executor is invoked later, somewhere else. The model has the same shape for both, so this rule
     * treats every reference as an immediate reach - which is right for the defect it was widened to catch and
     * conservative everywhere else. It is also why constructor calls are not walked; see
     * {@link #notReachBlockingCalls()} for that measurement.
     *
     * <p>Closing the block gap needs bytecode inspection rather than ArchUnit. Until someone wants
     * that, the honest position is that this rule covers a named, enumerable set and says so.
     */
    @ArchTest
    static final ArchRule rebalanceCallbacksMustNotBlock =
            methods()
                    .that(areRebalanceCallbacks())
                    .should(notReachBlockingCalls())
                    .as("No method reachable from a rebalance callback may block: it runs inside poll(), " +
                            "so waiting there burns max.poll.interval.ms and can evict the member. " +
                            "Decline (tryLock) rather than wait. See confluentinc#857.");

    /** Blocking calls a rebalance callback must never reach, transitively. */
    private static final Set<String> BLOCKING_CALLS = new HashSet<>(Arrays.asList(
            "java.lang.Thread.sleep(long)",
            "java.util.concurrent.locks.Lock.lock()",
            "java.util.concurrent.locks.Lock.lockInterruptibly()",
            "java.util.concurrent.locks.ReentrantLock.lock()",
            "java.util.concurrent.locks.ReentrantLock.lockInterruptibly()",
            "java.util.concurrent.CountDownLatch.await()",
            // Added 2026-08-31 by the astubbs/parallel-consumer#29 defect-class sweep. The original
            // list named only what the two known defects used, which meant the rule answered a
            // narrower question than its own description claimed.
            "java.lang.Object.wait()",
            "java.lang.Object.wait(long)",
            "java.lang.Thread.join()",
            "java.lang.Thread.join(long)",
            "java.util.concurrent.Semaphore.acquire()",
            "java.util.concurrent.locks.Condition.await()",
            "java.util.concurrent.Future.get()",
            "java.util.concurrent.CompletableFuture.get()",
            "java.util.concurrent.CompletableFuture.join()",
            "java.util.concurrent.BlockingQueue.take()",
            "java.util.concurrent.BlockingQueue.put(java.lang.Object)",
            "java.util.concurrent.locks.ReentrantReadWriteLock$ReadLock.lock()",
            "java.util.concurrent.locks.ReentrantReadWriteLock$WriteLock.lock()"
    ));

    /**
     * Known violations, each an open defect rather than an accepted design.
     *
     * <p><b>It is EMPTY, and that is the point: this rule now passes on merit.</b> Do not read the emptiness as
     * "the mechanism was removed" - the set is kept, and so is the keying below, because an exemption is how a
     * newly-found reach gets recorded as a defect on the books rather than deleted from the report. Adding one
     * back needs a named owner and a tracking note, exactly as the eighteen deleted here had.
     *
     * <p><b>Keyed on {@code root => target}, not on the root alone.</b> A root-keyed exemption silences
     * that callback for EVERY blocking call, so accepting one known defect would hide the next,
     * unrelated one - a gate that goes quiet exactly where it has already found something is worse
     * than one that never looked. That is not a hypothetical here: the root-keyed form was concealing a second,
     * unrelated violation inside the method it exempted, and only re-keying surfaced it.
     *
     * <p><b>What was here, and what emptied it.</b> Eighteen keys, all one defect: every rebalance callback
     * reached {@code RetryQueue.remove} - by direct call through {@code ShardManager.removeWorkFromShardFor} on
     * the revoke and lost paths, and by METHOD REFERENCE ({@code .map(retryQueue::remove)}) through
     * {@code ShardManager.removeStaleContainers} on all three - and so reached its unbounded, FAIR
     * {@code WriteLock.lock()}. They are gone because the callbacks no longer touch that queue at all: they
     * remove from the shards, and {@code ShardManager.purgeDepartedRetryEntries()} collects what that leaves,
     * on the controller thread. Deleting the entries with the reaches still in place reports 24 violations (18
     * keys; the {@code @ControllerThreadOnly} half fires once per route), which is how the emptiness was
     * measured rather than assumed. The superseded alternative was astubbs/parallel-consumer#431, which routed
     * those callers onto a declining {@code tryRemove}; the write-up carrying both designs is
     * {@code docs/solutions/runtime-errors/retry-queue-write-lock-on-the-rebalance-path.md}.
     *
     * <p><b>One entry was retired earlier, and what replaced it is a bounded wait this list does not
     * name - deliberately.</b> {@code onPartitionsRevoked}'s {@code while (isTransactionCommittingInProgress())
     * Thread.sleep(100)} spin - confluentinc#548's fix, unbounded, transactional-mode only, the defect
     * behind astubbs/parallel-consumer#44 - is gone: in transactional mode the callback now hands its
     * commit to the control thread and waits on a {@code CompletableFuture} with a deadline
     * ({@code commitOnRevokeViaTheControlThread}, which carries the reasoning). That is
     * {@code CompletableFuture.get(long, TimeUnit)}, and {@link #BLOCKING_CALLS} names the untimed
     * {@code get()} and {@code join()} but not the timed form. Keep it that way, or add the timed form
     * together with a {@code root => target} exemption for that one reach: the wait is safe there
     * because a transactional commit needs nothing from the poll thread, which is the opposite of the
     * edge both known deadlocks ran along, and it is bounded by the same timeout the inline commit's
     * own lock acquisition had.
     */
    private static final Set<String> KNOWN_BLOCKING_VIOLATIONS = new HashSet<>();


    private static DescribedPredicate<JavaMethod> areRebalanceCallbacks() {
        return new DescribedPredicate<>("are Kafka rebalance callbacks") {
            @Override
            public boolean test(JavaMethod method) {
                String name = method.getName();
                return (name.equals("onPartitionsRevoked")
                        || name.equals("onPartitionsAssigned")
                        || name.equals("onPartitionsLost"))
                        && method.getOwner().getPackageName().startsWith("bz.stub.parallelconsumer");
            }
        };
    }

    /**
     * The walk. Three access kinds are followed, and the second is the one that had to be added.
     * <p>
     * <b>A method CALL and a method REFERENCE are different accesses in ArchUnit's model</b>, returned by
     * different accessors and never by each other's. {@code getMethodCallsFromSelf()} alone therefore misses
     * {@code retryQueue::remove} entirely, which is how the retry queue's write lock stayed off this rule's
     * report while three callbacks reached it - see the rule's own javadoc. Both kinds carry the same
     * {@code getTarget().getFullName()} and both resolve to a {@link JavaMethod}, so one deny-list check and
     * one enqueue serve both.
     * <p>
     * <b>CONSTRUCTOR calls are deliberately NOT walked, and that was measured rather than assumed.</b>
     * {@code getConstructorCallsFromSelf()} exists and enqueuing what it returns is a two-line change; doing it
     * on 2026-09-03 turned this rule red on a reach no callback makes.
     * {@code OffsetMapCodecManager.loadPartitionStateForAssignment} calls {@code PCModule.workManager()}, a lazy
     * singleton accessor whose body contains {@code new WorkManager(..)}, whose constructor calls
     * {@code initMetrics()}, which registers {@code WorkManager::getNumberOfWorkQueuedInShardsAwaitingSelection}
     * as a gauge - and that reads the retry queue under its read lock. In production the accessor returns an
     * object built long before, and the gauge runs on a metrics scrape; statically it is a path from
     * {@code onPartitionsAssigned} to {@code ReadLock.lock()}. Walking constructors makes every factory call a
     * reach into whatever the constructed object wires up, so the widening buys a shape nobody has hit and
     * costs a false red today. Revisit it with a way to tell an invoked reference from a stored one.
     */
    private static ArchCondition<JavaMethod> notReachBlockingCalls() {
        return new ArchCondition<>("not reach a blocking call, transitively") {
            @Override
            public void check(JavaMethod root, ConditionEvents events) {
                Set<String> visited = new HashSet<>();
                // JavaCodeUnit rather than JavaMethod, so a constructor can be enqueued alongside a method
                Deque<JavaCodeUnit> queue = new ArrayDeque<>();
                queue.add(root);
                while (!queue.isEmpty()) {
                    JavaCodeUnit current = queue.poll();
                    if (!visited.add(current.getFullName())) {
                        continue;
                    }
                    for (JavaMethodCall call : current.getMethodCallsFromSelf()) {
                        inspectReach(root, current, "call", call.getTarget().getFullName(),
                                call.getTarget().resolveMember(), events, queue);
                    }
                    for (JavaMethodReference reference : current.getMethodReferencesFromSelf()) {
                        inspectReach(root, current, "method reference", reference.getTarget().getFullName(),
                                reference.getTarget().resolveMember(), events, queue);
                    }
                }
            }
        };
    }

    /**
     * One reach, whatever kind of access produced it: check the target against the deny list, then - once it is
     * resolved as our own code - against {@link ControllerThreadOnly} and the synchronized-method modifier,
     * then walk into it.
     * <p>
     * The deny-list check runs on the target's NAME and needs no resolution, which is what lets it cover the JDK.
     * The annotation check necessarily runs on the resolved member, so it can only ever fire on this codebase -
     * which is the whole point of it: it is the half of the rule the JDK deny list cannot express.
     *
     * @param kind     how {@code target} was reached, for the violation message - a reader has to be able to
     *                 tell a {@code foo::bar} reach from a {@code foo.bar()} one, because the fix differs
     * @param resolved the reached code unit, absent when the target is outside the imported classes; the JDK and
     *                 the Kafka client are the boundary and are deliberately not walked
     */
    private static void inspectReach(JavaMethod root,
                                     JavaCodeUnit from,
                                     String kind,
                                     String target,
                                     Optional<? extends JavaCodeUnit> resolved,
                                     ConditionEvents events,
                                     Deque<JavaCodeUnit> queue) {
        if (BLOCKING_CALLS.contains(target)
                && !KNOWN_BLOCKING_VIOLATIONS.contains(root.getFullName() + " => " + target)) {
            events.add(SimpleConditionEvent.violated(root,
                    root.getFullName() + " reaches blocking " + kind + " " + target
                            + " via " + from.getFullName()
                            + " - a rebalance callback runs inside poll() and must not wait. "
                            + "Decline instead (tryLock), or move the work off the poll thread."));
        }
        // resolveMember() already yields a code unit, so an instanceof here is a null check wearing a type
        // check - which is what BadInstanceof flagged.
        resolved.ifPresent(reached -> {
            if (reached.getOwner().getPackageName().startsWith("bz.stub.parallelconsumer")) {
                // A method the codebase itself declares as "may wait", reported exactly like a deny-listed JDK
                // call: same root => target exemption key, same message shape. The owner is checked too because
                // the annotation targets TYPE as well as METHOD, and a class-level declaration that the walk
                // ignored would be a silent gap rather than a narrower rule.
                if ((reached.isAnnotatedWith(ControllerThreadOnly.class)
                        || reached.getOwner().isAnnotatedWith(ControllerThreadOnly.class))
                        && !KNOWN_BLOCKING_VIOLATIONS.contains(root.getFullName() + " => " + target)) {
                    events.add(SimpleConditionEvent.violated(root,
                            root.getFullName() + " reaches @ControllerThreadOnly " + kind + " " + target
                                    + " via " + from.getFullName()
                                    + " - that method declares that it may wait, and a rebalance callback runs "
                                    + "inside poll() and must not wait. "
                                    + "Decline instead (tryLock), or move the work off the poll thread."));
                }
                // A synchronized METHOD keeps its modifier in the class file, so unlike a synchronized block
                // it is visible here. Entering one from a rebalance callback is an unbounded wait on whoever
                // holds the monitor.
                if (reached.getModifiers().contains(JavaModifier.SYNCHRONIZED)) {
                    events.add(SimpleConditionEvent.violated(root,
                            root.getFullName() + " reaches synchronized method "
                                    + reached.getFullName() + " via " + from.getFullName()
                                    + " - entering a monitor from a rebalance callback waits "
                                    + "for whoever holds it, inside poll()."));
                }
                queue.add(reached);
            }
        });
    }

    private static ArchCondition<JavaField> beInAllowedClasses(Set<String> allowedClassNames) {
        return new ArchCondition<>("be declared in an allowed class") {
            @Override
            public void check(JavaField field, ConditionEvents events) {
                String ownerName = field.getOwner().getName();
                if (!allowedClassNames.contains(ownerName)) {
                    events.add(SimpleConditionEvent.violated(field,
                            "Field " + field.getFullName() + " holds a Consumer/Producer reference but " +
                                    ownerName + " is not in the allowed list: " + allowedClassNames));
                }
            }
        };
    }
}
