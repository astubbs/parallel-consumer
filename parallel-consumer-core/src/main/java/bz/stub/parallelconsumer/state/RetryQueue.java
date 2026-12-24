package bz.stub.parallelconsumer.state;

/*-
 * Copyright (C) 2020-2024 Confluent, Inc.
 * Modifications Copyright (C) 2026 Antony Stubbs and contributors
 */

import bz.stub.parallelconsumer.ParallelConsumer;
import com.facebook.infer.annotation.ThreadConfined;
import lombok.EqualsAndHashCode;
import lombok.Getter;

import java.time.Instant;
import java.util.*;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.stream.Collectors;

/**
 * Custom Sorted Set implementation for the retry queue. Difference from standard Sorted Set is that it allows
 * uniqueness constraint to be based on different set of fields than sorting logic. Uniqueness is based on Topic,
 * Partition and Offset of the WorkContainer while sorting is done based on RetryDueAt, Topic, Partition and Offset.
 * <p>
 * To enable that - Set is implemented using two Maps - uniqueness map and sorted map - uniqueness map is used to link
 * the unique keys to sorting keys while sorted map is used to store the sorted elements.
 * <p>
 * Implementation is thread safe and uses ReadWriteLock to allow multiple readers or single writer. Due to use of the
 * locks - it is important to close the Iterator in timely fashion to release the lock and prevent deadlocks.
 * <p>
 * Only a subset of Set methods are implemented - add, remove, clear and iterator - as those are only methods used by
 * the Parallel Consumer code.
 *
 * <h2>INVARIANT: parked entries sort last, contiguously, and nothing before one is parked</h2>
 * An ascending walk that reaches a {@link WorkContainer#isParked()} entry can <b>stop</b>: every entry behind it is
 * parked too. {@code ShardManager.getLowestRetryTime()} is the caller that depends on this - it breaks out on the
 * first parked entry rather than walking a tail that, in park's steady state, is the whole queue.
 * <p>
 * It holds on three facts, all of which have to stay true:
 * <ul>
 *     <li><b>The comparator orders on {@code retryDueAt} first</b>, before topic, partition and offset.</li>
 *     <li><b>Parked implies {@code retryDueAt == }{@link java.time.Instant#MAX}</b>, the largest value the
 *     comparator can see. {@code WorkContainer.updateFailureHistory} writes {@code parkedReason} and
 *     {@code retryDueAt} as an adjacent pair off the same carried exception, and {@code computeRetryDueAt} returns
 *     {@code Instant.MAX} on exactly the branch that sets a park reason - one write site each, so the two cannot
 *     disagree.</li>
 *     <li><b>The sort key is snapshotted at insertion</b> - {@code WorkContainerSortKey.of} copies
 *     {@code getRetryDueAt()} into an immutable key - so an entry's position cannot drift from the container's
 *     live state. A container's park state changes only inside the failure path, which is reachable only while it
 *     is claimed, and claiming removes it from this queue first; it returns through {@code add} with a fresh key.
 *     <b>There is no mutate-in-place path.</b></li>
 * </ul>
 * <b>What would reopen it</b>: a comparator that leads with anything but {@code retryDueAt}; a second writer of
 * {@code WorkContainer.parkedReason} or {@code retryDueAt}; or any route that parks a container while it is
 * resident here. {@code RetryQueueParkedEntriesSortLastTest} pins the ordering itself; nothing can pin the absence
 * of a future mutator, so that one is on the next person to add one.
 */
public class RetryQueue {

    // No accessors: these are lock-protected, and handing them out bypasses every lock in this class.
    private final Map<WorkContainerKey, WorkContainerSortKey> unique = new HashMap<>();
    private final NavigableMap<WorkContainerSortKey, WorkContainer<?, ?>> sorted;

    private final Comparator<WorkContainerSortKey> comparator = Comparator
            .comparing(WorkContainerSortKey::getRetryDueAt)
            .thenComparing(WorkContainerKey::getTopic)
            .thenComparing(WorkContainerKey::getPartition)
            .thenComparing(WorkContainerSortKey::getOffset);

    private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock(true);

    public RetryQueue() {
        sorted = new TreeMap<>(comparator);
    }

    /**
     * Get the size of the set
     *
     * @return size of the set
     */
    public int size() {
        lock.readLock().lock();
        try {
            return unique.size();
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * Check if the set is empty
     *
     * @return true if the set is empty
     */
    public boolean isEmpty() {
        lock.readLock().lock();
        try {
            return unique.isEmpty();
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * Check if the set contains a work container - based on Topic, Partition and Offset
     */
    public boolean contains(final WorkContainer<?, ?> wc) {
        lock.readLock().lock();
        try {
            return unique.containsKey(WorkContainerKey.of(wc));
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * Clear the set
     */
    @ControllerThreadOnly
    public void clear() {
        lock.writeLock().lock();
        try {
            unique.clear();
            sorted.clear();
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Iterator over the sorted set. Access is guarded by Read lock - so it is really important for it to be closed in
     * timely fashion to release the lock.
     *
     * @return iterator
     */
    public RetryQueueIterator iterator() {
        lock.readLock().lock();
        return new RetryQueueIterator(lock, sorted.values().iterator());
    }

    /**
     * Add a work container to the set. Method follows Set.add() behaviour, returning true if the element was not
     * already present.
     *
     * @param workContainer to add
     * @return true if the element was not already present
     */
    @ControllerThreadOnly
    public boolean add(final WorkContainer<?, ?> workContainer) {
        lock.writeLock().lock();
        try {
            WorkContainerKey newKey = WorkContainerKey.of(workContainer);
            WorkContainerSortKey newSortKey = WorkContainerSortKey.of(workContainer);

            WorkContainerSortKey existing = unique.put(newKey, newSortKey);
            if (existing != null) {
                sorted.remove(existing);
            }
            sorted.put(newSortKey, workContainer);
            // interface is set based, so return boolean indicating if element was not present.
            return existing == null;
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Remove a work container from the set, WAITING for the write lock. Method follows Set.remove() behaviour,
     * returning true if the element was present.
     * <p>
     * {@link ControllerThreadOnly} states the contract and names its check: the broker-poll thread must not reach
     * this method, because a rebalance callback that waits here waits inside {@code poll()}.
     * <p>
     * <b>There is no declining alternative on this class, deliberately.</b> The rebalance callbacks do not ask
     * this queue for anything at all - they remove from the shards, and
     * {@link ShardManager#purgeDepartedRetryEntries()} collects whatever entries that leaves, on the controller
     * thread where waiting is allowed. A {@code tryRemove} was the superseded astubbs/parallel-consumer#431
     * design; the write-up that carries both is
     * {@code docs/solutions/runtime-errors/retry-queue-write-lock-on-the-rebalance-path.md}.
     *
     * @param workContainer the container to remove
     * @return true if the element was present
     */
    @ControllerThreadOnly
    public boolean remove(final WorkContainer<?, ?> workContainer) {
        lock.writeLock().lock();
        try {
            WorkContainerKey newKey = WorkContainerKey.of(workContainer);
            WorkContainerSortKey existing = unique.remove(newKey);
            if (existing != null) {
                sorted.remove(existing);
            }
            return existing != null;
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Remove all specified work containers from the set. Method follows Set.removeAll() behaviour, returning true if
     * the set was modified.
     * <p>
     * The parameter is wildcarded rather than generic because the body only ever asks a container for its
     * topic, partition and offset ({@code WorkContainerKey.of}), which needs no type arguments - and
     * {@link ShardManager#purgeDepartedRetryEntries()} collects {@code WorkContainer<?, ?>} out of this queue's
     * own iterator, which no {@code <K, V>} signature can accept without an unchecked cast.
     *
     * @param toRemove collection of work containers to remove
     * @return true if the set was modified
     */
    @ControllerThreadOnly
    public boolean removeAll(Collection<? extends WorkContainer<?, ?>> toRemove) {
        // GUARD ON THE CALLER'S OWN LIST, never on `unique`. The original fast path read
        // `unique.isEmpty()` with no lock held while writers mutate it under the write lock, so the
        // JMM permitted a stale `true` and this method could return false having removed nothing -
        // leaving a container in the retry queue while it was also in flight.
        //
        // Deleting it outright was the first fix and it was wrong about the cost: the claim was that
        // the guard "only saved one uncontended lock acquisition on an empty queue". It is not
        // uncontended and it is not once. `ProcessingShard.getWorkIfAvailable` calls this
        // unconditionally, `ShardManager` calls that in a loop over shards, and that runs every
        // control-loop tick - so it is one acquisition per shard per tick, bounded by key
        // cardinality under KEY ordering. The lock is FAIR, so it queues rather than barges and
        // blocks readers behind it, including `iterator()`, which holds the read lock for a whole
        // iteration.
        //
        // `toRemove.isEmpty()` restores the fast path with none of the hazard: the list is the
        // caller's, freshly built by `workTaken.stream().filter(...)`, shared with no other thread.
        // It is also the more precise question - nothing to remove means nothing to do, whatever the
        // queue currently holds.
        if (toRemove == null || toRemove.isEmpty()) {
            return false;
        }
        lock.writeLock().lock();
        try {
            List<WorkContainerKey> keysToRemove = toRemove.stream().map(WorkContainerKey::of).collect(Collectors.toList());
            boolean modified = false;
            for (WorkContainerKey wcKey : keysToRemove) {
                WorkContainerSortKey existing = unique.remove(wcKey);
                if (existing != null) {
                    sorted.remove(existing);
                    modified = true;
                }
            }
            return modified;
        } finally {
            lock.writeLock().unlock();
        }
    }

    public WorkContainer<?, ?> last() {
        lock.readLock().lock();
        try {
            return sorted.isEmpty() ? null : sorted.lastEntry().getValue();
        } finally {
            lock.readLock().unlock();
        }
    }

    public WorkContainer<?, ?> first() {
        lock.readLock().lock();
        try {
            return sorted.isEmpty() ? null : sorted.firstEntry().getValue();
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * Returns a pair of values - current retry queue size and number of work containers that are ready to be retried
     * Method is combined to provide consistent view of the queue - both values calculated while locked with same read
     * lock preventing racing updates between two reads.
     *
     * @return pair of values - current retry queue size and number of work containers that are ready to be retried
     */
    public ParallelConsumer.Tuple<Integer, Long> getQueueSizeAndNumberReadyToBeRetried() {
        lock.readLock().lock();
        try {
            return new ParallelConsumer.Tuple<>(sorted.size(), getNumberOfFailedWorkReadyToBeRetried());
        } finally {
            lock.readLock().unlock();
        }
    }

    private long getNumberOfFailedWorkReadyToBeRetried() {
        long count = 0;
        //First check if last element is ready to be retried - in that case all before it are ready too
        if (Optional.ofNullable(sorted.isEmpty() ? null : sorted.lastEntry().getValue()).map(WorkContainer::isDelayPassed).orElse(false)) {
            return sorted.size();
        }
        Iterator<WorkContainer<?, ?>> iterator = sorted.values().iterator();
        while (iterator.hasNext()) {
            WorkContainer<?, ?> workContainer = iterator.next();
            //count all work containers that are ready to be retried but not inflight yet
            if (workContainer.isDelayPassed()) {
                count++;
            } else {
                // early stop since retryQueue is sorted by retryDueAt
                break;
            }
        }
        return count;
    }


    @Getter
    @EqualsAndHashCode
    static class WorkContainerKey {
        private final String topic;
        private final Integer partition;
        private final Long offset;

        private WorkContainerKey(String topic, Integer partition, Long offset) {
            this.topic = topic;
            this.partition = partition;
            this.offset = offset;
        }

        static WorkContainerKey of(WorkContainer<?, ?> workContainer) {
            return new WorkContainerKey(workContainer.getTopicPartition().topic(),
                    workContainer.getTopicPartition().partition(),
                    workContainer.getCr().offset());
        }
    }

    @Getter
    @EqualsAndHashCode(callSuper = true)
    static class WorkContainerSortKey extends WorkContainerKey {
        private final Instant retryDueAt;

        private WorkContainerSortKey(final String topic, final Integer partition, final Long offset, Instant retryDueAt) {
            super(topic, partition, offset);
            this.retryDueAt = retryDueAt;
        }

        static WorkContainerSortKey of(WorkContainer<?, ?> workContainer) {
            return new WorkContainerSortKey(workContainer.getTopicPartition().topic(),
                    workContainer.getTopicPartition().partition(),
                    workContainer.getCr().offset(),
                    workContainer.getRetryDueAt());
        }
    }

    /**
     * Confined to the thread that opened it - {@link ThreadConfined#ANY} rather than a named thread, because
     * which one it is varies by caller and the invariant is that it is only ever the one.
     * <p>
     * <b>The lock discipline already required this.</b> {@link RetryQueue#iterator()} takes the queue's read
     * lock on the calling thread and {@link #close()} releases it, and a {@link ReentrantReadWriteLock} read
     * lock may only be released by its holder. An iterator that escaped to another thread could therefore never
     * be closed there: the unlock would throw {@link IllegalMonitorStateException} and strand the read lock,
     * blocking every writer for the life of the process. The guard below turns that into a refusal at the first
     * foreign call, naming both threads.
     * <p>
     * <b>Why the declaration is here and not just the guard.</b> RacerD reads {@code @ThreadConfined} and
     * reported four {@code THREAD_SAFETY_VIOLATION}s on {@code closed} without it - one unsynchronised
     * read/write pair on a class it had no reason to believe was confined. It is a declaration the analyser
     * consumes and does not check, which is why {@link #assertOnOwningThread} is beside it;
     * {@code RetryQueueIteratorConfinementTest} is what fails when the two disagree. The rule:
     * {@code parallel-consumer-core/src/main/java/bz/stub/parallelconsumer/AGENTS.md}, "Declare thread
     * confinement".
     * <p>
     * <b>{@link AutoCloseable}, not Kafka's {@code CloseableIterator}.</b> That interface is not Kafka public API,
     * and Kafka 4.4.0 moved it into {@code common.utils.internals}; implementing it made this class fail to load
     * there, killing the control thread on its first retry-queue scan (astubbs#539). {@code close()} is
     * redeclared without {@code throws}, so try-with-resources callers are unchanged.
     */
    @ThreadConfined(ThreadConfined.ANY)
    public static class RetryQueueIterator implements Iterator<WorkContainer<?, ?>>, AutoCloseable {
        private final ReentrantReadWriteLock lock;
        private final Iterator<WorkContainer<?, ?>> wrapped;

        /**
         * The thread that opened this iterator, and so the only one that may use or close it. Held rather than
         * merely asserted against the read lock's holder because {@link ReentrantReadWriteLock} does not expose
         * who holds a READ lock - {@code isWriteLockedByCurrentThread} has no read-side counterpart, and
         * {@code getReadHoldCount()} counts this thread's own holds, so it cannot tell "I am the opener" from
         * "I hold a read lock for some other reason".
         */
        private final Thread owner;

        private boolean closed;

        public RetryQueueIterator(ReentrantReadWriteLock lock, Iterator<WorkContainer<?, ?>> wrapped) {
            this.lock = lock;
            this.wrapped = wrapped;
            this.owner = Thread.currentThread();
            this.closed = false;
        }

        @Override
        public void close() {
            assertOnOwningThread("closing");
            lock.readLock().unlock();
            this.closed = true;
        }

        @Override
        public boolean hasNext() {
            assertOnOwningThread("hasNext on");
            if (closed) {
                throw new IllegalStateException("RetryQueueIterator is closed");
            }
            return wrapped.hasNext();
        }

        @Override
        public WorkContainer<?, ?> next() {
            assertOnOwningThread("next on");
            if (closed) {
                throw new IllegalStateException("RetryQueueIterator is closed");
            }
            return wrapped.next();
        }

        /**
         * The confinement declared above, asserted rather than trusted. Ordered BEFORE the closed check in every
         * caller: a foreign thread reading {@code closed} is the unsynchronised read the declaration promises
         * cannot happen, so answering it - even to refuse - would be honouring the wrong contract first.
         */
        private void assertOnOwningThread(String what) {
            Thread current = Thread.currentThread();
            if (current != owner) {
                throw new IllegalStateException("RetryQueueIterator is confined to the thread that opened it, '"
                        + owner.getName() + "', but " + what + " it was attempted on '" + current.getName()
                        + "'. It holds that thread's read lock on the queue, which only that thread can release.");
            }
        }
    }
}
