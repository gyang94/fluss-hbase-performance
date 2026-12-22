package benchmark.core;

import site.ycsb.measurements.Measurements;

import java.util.BitSet;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Function;

/** One worker submits keys directly. The client's queue supplies backpressure. */
abstract class LookupTracker<T> implements AutoCloseable {
    private final Function<Key, CompletableFuture<T>> lookup;
    final int width;
    private final Measurements measurements = Measurements.getMeasurements();
    private final AtomicReference<IllegalStateException> failure = new AtomicReference<>();
    // The submitting thread holds one reference until close, even if a future completes inline.
    private final AtomicLong pending = new AtomicLong(1);
    private final CompletableFuture<Void> drained = new CompletableFuture<>();

    LookupTracker(Function<Key, CompletableFuture<T>> lookup, int width) {
        this.lookup = lookup;
        this.width = width;
    }

    abstract void accept(Key key, T result, boolean verify, long start);

    final void track(Key key, boolean verify, Runnable onSuccess) {
        checkFailure();
        long start = System.nanoTime();
        var future = Objects.requireNonNull(lookup.apply(key), "Missing lookup future");
        pending.incrementAndGet();
        future.whenComplete((result, error) -> {
            try {
                if (error != null) {
                    fail(key, error);
                    return;
                }
                accept(key, result, verify, start);
                if (onSuccess != null) {
                    onSuccess.run();
                }
            } catch (RuntimeException e) {
                fail(key, e);
            } finally {
                release();
            }
        });
    }

    final void measure(String metric, long elapsedNanos) {
        measurements.measure(metric, (int) Math.min(elapsedNanos / 1000, Integer.MAX_VALUE));
    }

    private void fail(Key key, Throwable error) {
        failure.compareAndSet(null, new IllegalStateException("Lookup failed for " + key, error));
    }

    void checkFailure() {
        var error = failure.get();
        if (error != null) {
            throw error;
        }
    }

    private void release() {
        if (pending.decrementAndGet() == 0) {
            drained.complete(null);
        }
    }

    @Override
    public void close() {
        release();
        drained.join();
        checkFailure();
    }

    static final class Points extends LookupTracker<Event> {
        Points(Function<Key, CompletableFuture<Event>> lookup, int width) {
            super(lookup, width);
        }

        void submit(Key key, boolean verify, LongAdder completed) {
            track(key, verify, completed == null ? null : completed::increment);
        }

        /** A logical batch is only a latency and success counter, never a buffer or a send barrier. */
        void submitBatch(Key first, Iterator<Key> rest, int size, boolean verify, LongAdder completed) {
            long start = System.nanoTime();
            var remaining = new AtomicInteger(size);
            Runnable onSuccess = () -> {
                if (remaining.decrementAndGet() == 0) {
                    measure("BATCH-ACK", System.nanoTime() - start);
                    if (completed != null) {
                        completed.increment();
                    }
                }
            };
            track(first, verify, onSuccess);
            while (rest.hasNext()) {
                track(rest.next(), verify, onSuccess);
            }
        }

        @Override
        void accept(Key key, Event row, boolean verify, long start) {
            long elapsed = System.nanoTime() - start;
            if (row == null || !key.equals(row.key())) {
                throw new IllegalStateException("Expected " + key + ", got " + (row == null ? null : row.key()));
            }
            if (verify) {
                row.verify(width);
            }
            measure("READ-ACK", elapsed);
        }
    }

    static final class Prefixes extends LookupTracker<List<Event>> {
        private long submittedRows;
        private final LongAdder received = new LongAdder();
        private final LongAdder returned = new LongAdder();

        Prefixes(Function<Key, CompletableFuture<List<Event>>> lookup, int width) {
            super(lookup, width);
        }

        void submit(Key start, int count, boolean verify) {
            if (start.seq() != 0 || count != width) {
                throw new IllegalArgumentException("Expected a full prefix of " + width + " rows");
            }
            track(start, verify, null);
            submittedRows += count;
        }

        @Override
        void accept(Key start, List<Event> result, boolean verify, long submitted) {
            int size = result.size();
            if (size != width) {
                throw new IllegalStateException("Expected " + width + " prefix rows, got " + size);
            }
            // Prefix order is unspecified. Check membership and uniqueness without sorting or copying rows.
            var seen = new BitSet(width);
            for (Event event : result) {
                Key key = event.key();
                if (key.uid() != start.uid() || key.seq() >= width || seen.get(key.seq())) {
                    throw new IllegalStateException("Unexpected or duplicate prefix key " + key);
                }
                seen.set(key.seq());
                if (verify) {
                    event.verify(width);
                }
            }
            int delivered = seen.cardinality();
            if (delivered != width) {
                throw new IllegalStateException("Incomplete prefix for uid " + start.uid());
            }
            measure("SCAN-ACK", System.nanoTime() - submitted);
            received.add(size);
            returned.add(delivered);
        }

        long receivedRows() {
            return received.sum();
        }

        long returnedRows() {
            return returned.sum();
        }

        @Override
        public void close() {
            super.close();
            if (returnedRows() != submittedRows) {
                throw new IllegalStateException("Expected " + submittedRows + " prefix rows, delivered " + returnedRows());
            }
        }
    }
}
