package benchmark.core;

import site.ycsb.measurements.Measurements;

import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/** Each worker submits directly to its client. Only cleanup waits for asynchronous callbacks. */
final class WriteTracker {
    static final String CONFIRMED = "benchmark.writes.confirmed";

    static boolean isAsync(Properties props) {
        return switch (props.getProperty("write.mode", "sync")) {
            case "sync" -> false;
            case "async" -> true;
            default -> throw new IllegalArgumentException("write.mode must be sync or async");
        };
    }

    private final Measurements measurements = Measurements.getMeasurements();
    private final AtomicReference<IllegalStateException> failure = new AtomicReference<>();
    private final AtomicLong failed = new AtomicLong();
    private final AtomicLong completed = new AtomicLong();
    private final CompletableFuture<Void> callbacksDone = new CompletableFuture<>();
    private long submitted;
    private volatile long finalCount = -1;

    void write(EventDB db, Event event, String metric) throws Exception {
        checkFailure();
        long start = System.nanoTime();
        var result = db.put(event);
        if (!db.asyncWrites()) {
            result.get();
            acknowledge(metric, start);
            submitted++;
            return;
        }

        submitted++;
        Key key = event.key();
        result.whenComplete((ignored, error) -> {
            try {
                if (error == null) {
                    acknowledge(metric, start);
                } else {
                    fail(key, error);
                }
            } catch (RuntimeException e) {
                fail(key, e);
            } finally {
                if (completed.incrementAndGet() == finalCount) {
                    callbacksDone.complete(null);
                }
            }
        });
    }

    private void acknowledge(String metric, long start) {
        long micros = (System.nanoTime() - start) / 1000;
        measurements.measure(metric, (int) Math.min(micros, Integer.MAX_VALUE));
    }

    private void fail(Key key, Throwable error) {
        failed.incrementAndGet();
        failure.compareAndSet(null, new IllegalStateException("Write failed for " + key, error));
    }

    void checkFailure() {
        var error = failure.get();
        if (error != null) {
            throw error;
        }
    }

    void finish(EventDB db) throws Exception {
        try {
            db.flushWrites();
            // HBase flush dispatches pending writes. Callbacks can finish before or after it returns.
            if (db.asyncWrites()) {
                finalCount = submitted;
                if (completed.get() < submitted) {
                    callbacksDone.join();
                }
            }
            checkFailure();
        } finally {
            long confirmed = db.asyncWrites() ? completed.get() - failed.get() : submitted;
            db.getProperties().merge(CONFIRMED, Long.toString(confirmed),
                    (a, b) -> Long.toString(Long.parseLong((String) a) + Long.parseLong((String) b)));
        }
    }
}
