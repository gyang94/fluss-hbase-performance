package benchmark.core;

import site.ycsb.DB;
import site.ycsb.Status;
import site.ycsb.Workload;
import site.ycsb.WorkloadException;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Properties;
import java.util.Random;
import java.util.concurrent.atomic.LongAdder;
import java.util.stream.IntStream;

import static benchmark.core.Scenario.*;

/** Each logical operation invokes one measured YCSB DB call. */
public final class EventWorkload extends Workload {
    private Scenario scenario;
    private String table;
    private long seed;
    private int users;
    private int width;
    private int readPercent;
    private int scanPercent;
    private int verifyPercent;
    private int insertStart;
    private int expectedWrites;
    private int expectedMixedOps;
    private Properties run;
    private final LongAdder submittedWrites = new LongAdder();
    private final LongAdder successfulMixedReads = new LongAdder();
    private int[] permutation;
    private BatchLookup batch;
    private final LongAdder successfulBatches = new LongAdder();

    @Override
    public void init(Properties props) throws WorkloadException {
        boolean load = !Boolean.parseBoolean(props.getProperty("dotransactions", "true"));
        try {
            WriteTracker.isAsync(props);
        } catch (IllegalArgumentException e) {
            throw new WorkloadException(e.getMessage(), e);
        }
        run = props;
        run.remove(EventDB.FAILED);
        run.setProperty(WriteTracker.CONFIRMED, "0");
        scenario = Scenario.valueOf(props.getProperty("scenario", "G01"));
        int rows = Integer.parseInt(props.getProperty("recordcount", "0"));
        int threads = Integer.parseInt(props.getProperty("threadcount", "1"));
        int count = Integer.parseInt(props.getProperty(load ? "insertcount" : "operationcount",
                load ? Integer.toString(rows) : "0"));
        int seconds = Integer.parseInt(props.getProperty("maxexecutiontime", "0"));
        insertStart = Integer.parseInt(props.getProperty("insertstart", "0"));
        verifyPercent = Integer.parseInt(props.getProperty("verifypercent", "1"));
        seed = Long.parseLong(props.getProperty("seed", "20261216"));
        width = WorkloadSettings.width(scenario, props);
        users = rows / width;
        int minUsers = scenario == M05 ? 100 : scenario.crossUser() ? 11 : 1;
        if (rows % width != 0 || users < minUsers || verifyPercent < 0 || verifyPercent > 100) {
            throw new WorkloadException("Use whole prefixes, at least " + minUsers
                    + " users and verifypercent in [0,100]");
        }
        boolean fullUpdate = !load && scenario == U01;
        boolean countedMix = !load && scenario.countedMix();
        if (fullUpdate && count != 0 && count != rows) {
            throw new WorkloadException("U01 updates every key once. Set operationcount=0 or recordcount");
        }
        if ((fullUpdate || countedMix) && count == 0) {
            count = rows;
            props.setProperty("operationcount", Integer.toString(rows));
        }
        if (threads < 1 || (count > 0 && threads > count)
                || (!load && scenario.mixed() && threads > width)) {
            throw new WorkloadException("Invalid threadcount for the operation count or write key space");
        }
        if (load && (count < 1 || insertStart < 0 || insertStart > rows - count)) {
            throw new WorkloadException("insertstart and insertcount must fit within recordcount");
        }
        // YCSB reads the timer before init(), so changing it here cannot cancel a timed stop.
        expectedWrites = (load && scenario == I01) || fullUpdate ? count : 0;
        expectedMixedOps = countedMix ? count : 0;
        if (countedMix && seconds != 0) {
            throw new WorkloadException(scenario + " must finish by operation count. Set maxexecutiontime=0");
        }
        if (expectedWrites > 0 && seconds != 0) {
            throw new WorkloadException(scenario + " must finish by row count. Set maxexecutiontime=0");
        }
        if (!load && (scenario == I01 || count < 0 || seconds < 0 || (count == 0 && seconds == 0))) {
            throw new WorkloadException("Use load for I01. Run needs operationcount or maxexecutiontime");
        }
        if (!load && count == 0 && seconds > 0) {
            // YCSB 0.17.0 caps worker count at operationcount after workload initialization.
            // Keep workers active until maxexecutiontime instead of starting zero workers.
            props.setProperty("operationcount", Integer.toString(Integer.MAX_VALUE));
        }
        submittedWrites.reset();
        successfulMixedReads.reset();
        batch = !load && scenario.batch() ? BatchLookup.from(scenario, users, props) : null;
        if (!load && scenario.mixed()) {
            readPercent = WorkloadSettings.integer(scenario, props, "mixed.read.percent", 0, 100);
            scanPercent = scenario == M04
                    ? WorkloadSettings.integer(scenario, props, "mixed.scan.percent", 0, 100 - readPercent) : 0;
        }
        successfulBatches.reset();
        table = props.getProperty("table", "events") + "_c" + width;
        props.setProperty("table", table);
        props.setProperty("scenario", scenario.name());

        // Shared read-only permutation, created once before YCSB starts its measurement window.
        int size = load || fullUpdate ? rows : scenario == M05 ? users : 0;
        permutation = IntStream.range(0, size).toArray();
        Random random = new Random(seed);
        for (int i = size - 1; i > 0; i--) {
            int j = random.nextInt(i + 1);
            int tmp = permutation[i];
            permutation[i] = permutation[j];
            permutation[j] = tmp;
        }
    }

    @Override
    public Object initThread(Properties props, int id, int threads) {
        return new Cursor(id, threads, seed);
    }

    @Override
    public void cleanup() throws WorkloadException {
        long submitted = submittedWrites.sum();
        long confirmed = Long.parseLong(run.getProperty(WriteTracker.CONFIRMED));
        if (submitted > 0 || expectedWrites > 0 || confirmed > 0) {
            System.err.printf("[WRITE] mode=%s submitted=%d confirmed=%d%n",
                    run.getProperty("write.mode", "sync"), submitted, confirmed);
        }
        if (run.containsKey(EventDB.FAILED) || submitted != confirmed
                || (expectedWrites > 0 && submitted != expectedWrites)) {
            throw new WorkloadException("Incomplete " + scenario + " for " + table
                    + ", submitted=" + submitted + (expectedWrites > 0 ? " expected=" + expectedWrites : "")
                    + " confirmed=" + confirmed);
        }
        if (expectedMixedOps > 0) {
            long reads = successfulMixedReads.sum();
            long completed = reads + confirmed;
            System.err.printf("[MIXED] scenario=%s reads=%d updates=%d completed=%d expected=%d%n",
                    scenario, reads, confirmed, completed, expectedMixedOps);
            if (completed != expectedMixedOps) {
                throw new WorkloadException("Incomplete " + scenario + " for " + table
                        + ", completed=" + completed + " expected=" + expectedMixedOps);
            }
        }
        if (batch != null) {
            long completed = successfulBatches.sum();
            System.err.printf("[BATCH-READ] scenario=%s size=%d batches=%d keys=%d%n",
                    scenario, batch.size(), completed, completed * batch.size());
        }
        System.err.println("[BENCHMARK-DONE] " + table);
    }

    @Override
    public boolean doInsert(DB db, Object state) {
        return writeShuffledRow(db, insertStart + ((Cursor) state).next(), false);
    }

    private boolean writeShuffledRow(DB db, long index, boolean update) {
        int id = permutation[Math.toIntExact(index)];
        Key key = new Key(id / width, id % width);
        var fields = Event.generate(key, width, update ? index + 1 : 0).fields();
        Status status = update ? db.update(table, key.external(), fields) : db.insert(table, key.external(), fields);
        if (!success(status, key)) {
            return false;
        }
        submittedWrites.increment();
        return true;
    }

    @Override
    public boolean doTransaction(DB db, Object state) {
        Cursor cursor = (Cursor) state;
        try {
            if (batch != null) {
                return readBatch(db, cursor);
            }
            return transaction(db, cursor);
        } catch (IllegalStateException e) {
            System.err.println("[BENCHMARK-ERROR] " + e.getMessage());
            requestStop();
            return false;
        }
    }

    private boolean readBatch(DB db, Cursor cursor) {
        var keys = batch.draw(cursor.random).iterator();
        Key first = keys.next();
        boolean verify = cursor.sampling.nextInt(100) < verifyPercent;
        var result = new EventDB.BatchResult(keys, batch.size(), verify, successfulBatches);
        if (!success(db.read(table, first.external(), null, result), first)) {
            return false;
        }
        if (result.deferred) {
            return true;
        }
        if (verify) {
            for (int i = 0; i < result.sizeInKeys; i++) {
                Event.fromFields(result.requested.get(i), result, i + ".").verify(width);
            }
        }
        successfulBatches.increment();
        return true;
    }

    private boolean transaction(DB db, Cursor cursor) {
        long index = cursor.next();
        if (scenario == U01) {
            return writeShuffledRow(db, index, true);
        }
        int slot = (int) (index % 100);
        Scenario op = scenario;
        if (scenario.mixed()) {
            cursor.prepareBlock(readPercent, scanPercent, seed, index / 100);
            op = cursor.operations[slot];
        }
        Random random = cursor.random;
        int uid;
        if (scenario == M05) {
            int top = users / 100;
            uid = permutation[cursor.hot[slot] ? random.nextInt(top) : top + random.nextInt(users - top)];
        } else {
            uid = random.nextInt(op.crossUser() ? users - 10 : users);
        }
        if (op == U01) {
            // Mixed workloads keep random updates partitioned by worker.
            int choices = (width - 1 - cursor.id) / cursor.threads + 1;
            Key key = new Key(uid, cursor.id + random.nextInt(choices) * cursor.threads);
            Event event = Event.generate(key, width, index + 1);
            if (!success(db.update(table, key.external(), event.fields()), key)) {
                return false;
            }
            submittedWrites.increment();
            return true;
        }

        int bound = op.point() ? width : width - op.window() + 1;
        Query query = Query.of(op, op == G02 ? users + uid : uid, random.nextInt(bound), width);
        boolean verify = cursor.sampling.nextInt(100) < verifyPercent;
        return read(db, query, verify);
    }

    private boolean read(DB db, Query query, boolean verify) {
        Key key = query.start();
        Scenario op = query.op();
        if (op.point()) {
            var result = new EventDB.PointResult(verify, successfulMixedReads);
            if (!success(db.read(table, key.external(), null, result), key)) {
                return false;
            }
            if (result.deferred) {
                return true;
            }
            if (verify && op != G02) {
                Event.fromFields(key, result).verify(width);
            }
            if (expectedMixedOps > 0) {
                successfulMixedReads.increment();
            }
        } else {
            var result = new EventDB.ScanRows(verify);
            if (!success(db.scan(table, key.external(), query.expectedCount(), null, result), key)) {
                return false;
            }
            if (verify && !result.deferred) {
                var rows = new ArrayList<Event>(result.size());
                for (var fields : result) {
                    rows.add(Event.fromFields(Key.decode(fields.get("key").toArray()), fields));
                }
                query.verify(rows);
            }
        }
        return true;
    }

    private boolean success(Status status, Key key) {
        if (status.isOk()) {
            return true;
        }
        System.err.println("[BENCHMARK-ERROR] " + key + " " + status);
        requestStop();
        return false;
    }

    // YCSB gives the first remainder workers one extra request. Striding covers [0, count).
    private static final class Cursor {
        final int id;
        final int threads;
        final Random random;
        final Random sampling;
        final Scenario[] operations = new Scenario[100];
        final boolean[] hot = new boolean[100];
        long index;
        long block = -1;

        Cursor(int id, int threads, long seed) {
            this.id = id;
            this.threads = threads;
            index = id;
            random = new Random(seed + id);
            sampling = new Random(~seed + id);
        }

        long next() {
            long current = index;
            index += threads;
            return current;
        }

        void prepareBlock(int reads, int scans, long seed, long number) {
            if (block == number) {
                return;
            }
            block = number;
            Arrays.fill(operations, 0, reads, G01);
            Arrays.fill(operations, reads, 100 - scans, U01);
            Arrays.fill(operations, 100 - scans, 100, S01);
            Arrays.fill(hot, false);
            Arrays.fill(hot, 0, 80, true);
            Random rng = new Random(seed ^ number);
            for (int i = 99; i > 0; i--) {
                int j = rng.nextInt(i + 1);
                Scenario tmp = operations[i];
                operations[i] = operations[j];
                operations[j] = tmp;
                j = rng.nextInt(i + 1);
                boolean swap = hot[i];
                hot[i] = hot[j];
                hot[j] = swap;
            }
        }
    }
}
