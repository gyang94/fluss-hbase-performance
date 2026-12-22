package benchmark.core;

import site.ycsb.ByteArrayByteIterator;
import site.ycsb.ByteIterator;
import site.ycsb.DB;
import site.ycsb.DBException;
import site.ycsb.Status;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.Vector;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Function;

/** Both bindings expose the same full-row YCSB contract. One instance per YCSB worker. */
public abstract class EventDB extends DB {
    protected static final int SHARDS = 90;
    static final String FAILED = "benchmark.worker.failed";
    public record ScanResult(List<Event> rows, int received) {}

    private Scenario scenario;
    private int width;
    private boolean ready;
    private WriteTracker writes;
    private boolean asyncWrites;
    private LookupTracker.Points lookups;
    private LookupTracker.Prefixes prefixes;
    private long received;
    private long returned;

    protected abstract void open(Properties props, String table) throws Exception;
    protected abstract void createTable(int users) throws Exception;
    protected abstract void close() throws Exception;
    protected abstract CompletableFuture<?> put(Event event) throws Exception;
    protected abstract void flushWrites() throws Exception;

    /** Fallback for clients that instantiate the binding without its engine properties file. */
    protected String defaultWriteMode() {
        return "sync";
    }

    protected final boolean asyncWrites() {
        return asyncWrites;
    }

    protected abstract Event get(Key key) throws Exception;

    /** Bindings can stream single-key lookups for batch and mixed scenarios. */
    protected Function<Key, CompletableFuture<Event>> asyncLookup() {
        return null;
    }

    /** A prefix binding returns all rows of a single uid, in any order. */
    protected Function<Key, CompletableFuture<List<Event>>> asyncPrefixLookup() {
        return null;
    }

    // Carry the sampling decision through DBWrapper without writing into the vector after scan returns.
    static final class ScanRows extends Vector<HashMap<String, ByteIterator>> {
        final boolean verify;
        boolean deferred;

        ScanRows(boolean verify) {
            this.verify = verify;
        }
    }

    // DBWrapper forwards this map unchanged. Never populate a returned map from a callback.
    static class PointResult extends HashMap<String, ByteIterator> {
        final boolean verify;
        final LongAdder completed;
        boolean deferred;

        PointResult(boolean verify, LongAdder completed) {
            this.verify = verify;
            this.completed = completed;
        }
    }

    // Only a native multi-get needs the entire list of keys before it can start.
    static final class BatchResult extends PointResult {
        final Iterator<Key> remaining;
        final int sizeInKeys;
        List<Key> requested;

        BatchResult(Iterator<Key> remaining, int size, boolean verify, LongAdder completed) {
            super(verify, completed);
            this.remaining = remaining;
            this.sizeInKeys = size;
        }
    }

    /** Synchronous multi-get bindings preserve input order and use null for a missing key. */
    protected List<Event> getBatch(List<Key> keys) throws Exception {
        throw new UnsupportedOperationException("No native multi-get");
    }
    protected abstract ScanResult scan(Query query) throws Exception;

    @Override
    public final void init() {
        Properties props = getProperties();
        try {
            scenario = Scenario.valueOf(props.getProperty("scenario"));
            width = WorkloadSettings.width(scenario, props);
            boolean load = !Boolean.parseBoolean(props.getProperty("dotransactions", "true"));
            if (!load && (scenario.countedMix() || scenario.batch())) {
                var lookup = asyncLookup();
                if (lookup != null) {
                    lookups = new LookupTracker.Points(lookup, width);
                }
            } else if (!load && scenario == Scenario.P01) {
                var lookup = asyncPrefixLookup();
                if (lookup != null) {
                    prefixes = new LookupTracker.Prefixes(lookup, width);
                }
            }
            if (load || scenario == Scenario.U01 || scenario.mixed()) {
                // The workload also reads this shared property when reporting confirmations.
                props.putIfAbsent("write.mode", defaultWriteMode());
                asyncWrites = WriteTracker.isAsync(props);
                writes = new WriteTracker();
            }
            open(props, props.getProperty("table"));
            ready = true;
        } catch (Exception e) {
            // YCSB 0.17 skips the completion latch on init exceptions. Fail the first call instead.
            failure(e);
        }
    }

    // DBFactory gives all workers the same Properties. Never truncate an existing table.
    protected final void createOnLoad() throws Exception {
        Properties props = getProperties();
        if (Boolean.parseBoolean(props.getProperty("dotransactions", "true"))) {
            return;
        }
        synchronized (props) {
            if (Boolean.parseBoolean(props.getProperty("create", "true"))) {
                createTable(Integer.parseInt(props.getProperty("recordcount")) / width);
                props.setProperty("create", "false");
            }
        }
    }

    @Override
    public final void cleanup() throws DBException {
        // Drain both kinds of work before closing the client, even when one of them fails.
        try (AutoCloseable resources = this::close;
             var pendingPoints = lookups;
             var pendingPrefixes = prefixes) {
            if (ready && writes != null) {
                writes.finish(this);
            }
        } catch (Exception e) {
            failure(e);
            throw new DBException(e);
        }
        // Only report after all callbacks have consumed their results.
        if (prefixes != null) {
            received = prefixes.receivedRows();
            returned = prefixes.returnedRows();
        }
        if (received != 0 || returned != 0) {
            System.err.printf("[SCAN-ROWS] received=%d returned=%d%n", received, returned);
        }
    }

    @Override
    public final Status insert(String table, String key, Map<String, ByteIterator> values) {
        return write(key, values, "INSERT-ACK");
    }

    private Status write(String key, Map<String, ByteIterator> values, String metric) {
        if (!ready) {
            return Status.ERROR;
        }
        try {
            if (lookups != null) {
                lookups.checkFailure();
            }
            writes.write(this, Event.fromFields(Key.parse(key), values), metric);
            return Status.OK;
        } catch (Exception e) {
            return failure(e);
        }
    }

    @Override
    public final Status update(String table, String key, Map<String, ByteIterator> values) {
        return write(key, values, "UPDATE-ACK");
    }

    @Override
    public final Status read(String table, String key, Set<String> fields, Map<String, ByteIterator> result) {
        if (!ready) {
            return Status.ERROR;
        }
        try {
            if (scenario.batch()) {
                return readBatch(key, result);
            }
            Key requested = Key.parse(key);
            if (lookups != null) {
                writes.checkFailure();
                if (result instanceof PointResult point) {
                    point.deferred = true;
                    lookups.submit(requested, point.verify, point.completed);
                } else {
                    lookups.submit(requested, true, null);
                }
                return Status.OK;
            }
            Event row = get(requested);
            if (row == null) {
                return scenario == Scenario.G02 ? Status.OK : Status.NOT_FOUND;
            }
            if (scenario == Scenario.G02 || !requested.equals(row.key())) {
                return Status.UNEXPECTED_STATE;
            }
            result.putAll(row.fields());
            return Status.OK;
        } catch (Exception e) {
            return failure(e);
        }
    }

    // One measured YCSB operation. Only the synchronous path materializes the keys and fields.
    private Status readBatch(String request, Map<String, ByteIterator> result) throws Exception {
        List<Key> keys;
        if (result instanceof BatchResult batch) {
            Key first = Key.parse(request);
            if (lookups != null) {
                batch.deferred = true;
                lookups.submitBatch(first, batch.remaining, batch.sizeInKeys, batch.verify, batch.completed);
                return Status.OK;
            }
            keys = new ArrayList<>(batch.sizeInKeys);
            keys.add(first);
            batch.remaining.forEachRemaining(keys::add);
            batch.requested = keys;
        } else {
            // Also support callers supplying an existing comma-separated request.
            String[] encoded = request.split(",", -1);
            var iterator = Arrays.stream(encoded).map(Key::parse).iterator();
            if (lookups != null) {
                lookups.submitBatch(iterator.next(), iterator, encoded.length, true, null);
                return Status.OK;
            }
            keys = new ArrayList<>(encoded.length);
            iterator.forEachRemaining(keys::add);
        }
        List<Event> rows = getBatch(keys);
        if (rows.size() != keys.size()) {
            return Status.UNEXPECTED_STATE;
        }
        for (int i = 0; i < keys.size(); i++) {
            Event row = rows.get(i);
            if (row == null) {
                return Status.NOT_FOUND;
            }
            if (!keys.get(i).equals(row.key())) {
                return Status.UNEXPECTED_STATE;
            }
        }
        for (int i = 0; i < rows.size(); i++) {
            rows.get(i).putFields(result, i + ".");
        }
        return Status.OK;
    }

    @Override
    public final Status scan(String table, String start, int count, Set<String> fields,
                             Vector<HashMap<String, ByteIterator>> result) {
        if (!ready) {
            return Status.ERROR;
        }
        try {
            Scenario op = scenario == Scenario.M04 ? Scenario.S01 : scenario;
            Query query = new Query(op, Key.parse(start), width);
            if (prefixes != null) {
                if (result instanceof ScanRows rows) {
                    rows.deferred = true;
                    prefixes.submit(query.start(), count, rows.verify);
                } else {
                    prefixes.submit(query.start(), count, true);
                }
                return Status.OK;
            }
            ScanResult batch = scan(query);
            if (batch.rows().size() != count) {
                return Status.UNEXPECTED_STATE;
            }
            Key previous = null;
            Key end = query.end();
            for (Event row : batch.rows()) {
                Key key = row.key();
                if (key.compareTo(query.start()) < 0 || key.compareTo(end) >= 0) {
                    return Status.UNEXPECTED_STATE;
                }
                if (previous != null && !op.prefix()
                        && (op.reverse() ? previous.compareTo(key) <= 0 : previous.compareTo(key) >= 0)) {
                    return Status.UNEXPECTED_STATE;
                }
                previous = key;
                var values = row.fields();
                values.put("key", new ByteArrayByteIterator(row.key().bytes()));
                result.add(values);
            }
            received += batch.received();
            returned += result.size();
            return Status.OK;
        } catch (Exception e) {
            return failure(e);
        }
    }

    @Override
    public final Status delete(String table, String key) {
        return Status.NOT_IMPLEMENTED;
    }

    private Status failure(Exception e) {
        getProperties().setProperty(FAILED, "true");
        if (e instanceof InterruptedException) {
            Thread.currentThread().interrupt();
        }
        System.err.println("[BENCHMARK-ERROR] " + e);
        if (!(e instanceof IllegalArgumentException)) {
            e.printStackTrace(System.err);
        }
        return Status.ERROR;
    }
}
