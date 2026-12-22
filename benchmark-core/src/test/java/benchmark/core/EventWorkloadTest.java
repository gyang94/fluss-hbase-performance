package benchmark.core;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import site.ycsb.Status;
import site.ycsb.WorkloadException;
import site.ycsb.measurements.Measurements;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.HashMap;
import java.util.List;
import java.util.Properties;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.*;

class EventWorkloadTest {
    @BeforeAll
    static void measurements() {
        Measurements.setProperties(new Properties());
    }

    /** Test-only DB. YCSB constructs this binding through the same DBFactory as the real clients. */
    public static class Fixture extends EventDB {
        final List<Key> writes = new ArrayList<>();
        boolean corrupt;
        Scenario scenario;
        int width;

        protected void open(Properties props, String table) throws Exception {
            scenario = Scenario.valueOf(props.getProperty("scenario"));
            width = WorkloadSettings.width(scenario, props);
            createOnLoad();
        }

        protected void createTable(int users) {
            System.err.println("fixture: create table");
        }

        protected void close() {}

        protected CompletableFuture<Void> put(Event event) {
            event.verify(width);
            writes.add(event.key());
            return CompletableFuture.completedFuture(null);
        }

        protected void flushWrites() {}

        protected Event get(Key key) {
            if (key.uid() >= 100) {
                return null;
            }
            var row = Event.generate(key, width, 0);
            if (corrupt) {
                row.payload()[0] ^= 1;
            }
            return row;
        }

        protected List<Event> getBatch(List<Key> keys) {
            return keys.stream().map(this::get).toList();
        }

        protected ScanResult scan(Query query) {
            var rows = query.expectedKeys().stream()
                    .map(key -> Event.generate(key, query.width(), 0)).toList();
            return new ScanResult(rows, rows.size());
        }
    }

    public static class AsyncLookupFixture extends Fixture {
        @Override
        protected Function<Key, CompletableFuture<Event>> asyncLookup() {
            return key -> CompletableFuture.completedFuture(get(key));
        }

        @Override
        protected Function<Key, CompletableFuture<List<Event>>> asyncPrefixLookup() {
            return key -> CompletableFuture.completedFuture(scan(new Query(scenario, key, width)).rows());
        }
    }

    private static Properties settings(String scenario, boolean load) {
        var props = new Properties();
        props.setProperty("scenario", scenario);
        if (scenario.equals("B04")) {
            props.setProperty("lookup.batch.size", "500");
        }
        if (scenario.equals("M01") || scenario.equals("M02")) {
            props.setProperty("mixed.read.percent", scenario.equals("M01") ? "95" : "50");
        }
        props.setProperty("dotransactions", String.valueOf(!load));
        props.setProperty("recordcount", "100000");
        props.setProperty("operationcount", "100");
        props.setProperty("verifypercent", "100");
        return props;
    }

    /** All writes are accepted. Only final flush exposes the last failed write. */
    public static final class FailingFlushFixture extends Fixture {
        private final CompletableFuture<Void> pending = new CompletableFuture<>();

        protected CompletableFuture<Void> put(Event event) {
            return pending;
        }

        protected void flushWrites() {
            pending.completeExceptionally(new IllegalStateException("rejected at final flush"));
        }
    }

    @Test
    void lateAsyncFailureDoesNotPublishSuccessfulRun(@TempDir Path dir) throws Exception {
        Path log = dir.resolve("failed.log");
        var process = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-cp", System.getProperty("java.class.path"), "site.ycsb.Client", "-load",
                "-db", FailingFlushFixture.class.getName(), "-P", "../workloads/events",
                "-threads", "1", "-p", "recordcount=1000", "-p", "rows.per.user=1000",
                "-p", "scenario=I01", "-p", "insertcount=1", "-p", "write.mode=async")
                .redirectErrorStream(true).redirectOutput(log.toFile()).start();
        try {
            assertTrue(process.waitFor(15, TimeUnit.SECONDS));
            String output = Files.readString(log);
            assertTrue(output.contains("[BENCHMARK-ERROR]"), output);
            assertTrue(output.contains("rejected at final flush"), output);
            assertTrue(output.contains("[WRITE] mode=async submitted=1 confirmed=0"), output);
            assertFalse(output.contains("[BENCHMARK-DONE]"), output);
        } finally {
            process.destroyForcibly();
        }
    }

    @Test
    void oneReadPerBatchIncludingIntendedLatency(@TempDir Path dir) throws Exception {
        String run = runYcsb(dir, "-t", "-p", "scenario=B03", "-p", "lookup.batch.size=17",
                "-p", "operationcount=31", "-target", "1000");
        assertTrue(run.contains("[BATCH-READ] scenario=B03 size=17 batches=31 keys=527"), run);
        assertTrue(run.contains("[READ], Return=OK, 31"), run);
        assertTrue(run.contains("[Intended-READ], Operations, 31"), run);
        assertFalse(run.contains("[SCAN], Operations"), run);
    }

    @Test
    void firstWaveBatchGetCountsWholeBatches(@TempDir Path dir) throws Exception {
        String run = runYcsb(dir, "-t", "-P", "../workloads/B04.properties", "-p", "lookup.batch.size=500",
                "-p", "operationcount=9", "-p", "maxexecutiontime=0");
        assertTrue(run.contains("[BATCH-READ] scenario=B04 size=500 batches=9 keys=4500"), run);
        assertTrue(run.contains("[READ], Return=OK, 9"), run);
        assertTrue(run.contains("[READ], 99thPercentileLatency(us)"), run);
    }

    private static Properties readProfile(String id) throws Exception {
        var props = new Properties();
        try (var in = Files.newInputStream(Path.of("../workloads", id + ".properties"))) {
            props.load(in);
        }
        return props;
    }

    @Test
    void firstWaveProfilesSelectTheirOwnScenario() throws Exception {
        for (String id : List.of("I01", "B04", "P01", "U01", "M01", "M02")) {
            var profile = readProfile(id);
            assertEquals(id, profile.getProperty("scenario"));
            if (id.equals("B04") || id.equals("P01")) {
                assertTrue(Integer.parseInt(profile.getProperty("warmup.seconds")) >= 0);
                assertTrue(Integer.parseInt(profile.getProperty("maxexecutiontime")) > 0
                        || Integer.parseInt(profile.getProperty("operationcount")) > 0);
            } else {
                assertEquals("0", profile.getProperty("maxexecutiontime"), id);
            }
            if (id.equals("B04")) {
                assertTrue(Integer.parseInt(profile.getProperty("lookup.batch.size")) > 0);
            } else if (Scenario.valueOf(id).countedMix()) {
                assertTrue(Integer.parseInt(profile.getProperty("warmup.operationcount")) >= 0);
                assertTrue(Integer.parseInt(profile.getProperty("operationcount")) >= 0);
            }
        }
    }

    @Test
    void i01FinishesAllRowsAcrossWorkers(@TempDir Path dir) throws Exception {
        String run = runYcsb(dir, "-load", "-p", "scenario=I01", "-p", "recordcount=1000",
                "-p", "maxexecutiontime=0", "-target", "600");
        assertTrue(run.contains("[INSERT], Return=OK, 1000"), run);
        assertTrue(run.contains("[WRITE] mode=sync submitted=1000 confirmed=1000"), run);
        assertTrue(run.contains("[INSERT-ACK], Operations, 1000"), run);
        assertTrue(run.contains("[BENCHMARK-DONE] events_c1000"), run);
        assertFalse(run.contains("Maximum time elapsed"), run);
    }

    @Test
    void asyncAckMetricsUseYcsbRuntimeWithoutInflatingOperationCounts(@TempDir Path dir) throws Exception {
        String run = runYcsb(dir, "-load", "-p", "scenario=I01", "-p", "recordcount=1000",
                "-p", "write.mode=async");
        assertTrue(run.contains("[WRITE] mode=async submitted=1000 confirmed=1000"), run);
        assertTrue(run.contains("[INSERT], Return=OK, 1000"), run);
        assertTrue(run.contains("[INSERT-ACK], Operations, 1000"), run);
        assertTrue(run.contains("[INSERT-ACK], 99thPercentileLatency(us)"), run);
        double runtime = value(run, "[OVERALL], RunTime(ms), ");
        double rowsPerSecond = value(run, "[INSERT-ACK], Throughput(rows/sec), ");
        assertEquals(1_000_000 / runtime, rowsPerSecond, 0.001);
        assertEquals(value(run, "[OVERALL], Throughput(ops/sec), "), rowsPerSecond, 0.001);

        String mixed = runYcsb(dir, "-t", "-p", "scenario=M04", "-p", "operationcount=200",
                "-p", "write.mode=async");
        assertTrue(mixed.contains("[WRITE] mode=async submitted=30 confirmed=30"), mixed);
        assertTrue(mixed.contains("[UPDATE-ACK], Operations, 30"), mixed);
        assertEquals(30_000 / value(mixed, "[OVERALL], RunTime(ms), "),
                value(mixed, "[UPDATE-ACK], Throughput(rows/sec), "), 0.001);
    }

    private static double value(String report, String prefix) {
        return report.lines().filter(line -> line.startsWith(prefix))
                .mapToDouble(line -> Double.parseDouble(line.substring(prefix.length())))
                .findFirst().orElseThrow(() -> new AssertionError(report));
    }

    @Test
    void rejectsInvalidWriteModeBeforeOpeningClients() {
        var props = settings("M04", false);
        props.setProperty("write.mode", "unknown");
        assertThrows(WorkloadException.class, () -> new EventWorkload().init(props));
    }

    @Test
    @Timeout(5)
    void repeatedAsyncUpdatesGoStraightToTheClientUntilCleanup() throws Exception {
        var props = settings("M02", false);
        props.setProperty("write.mode", "async");
        var db = new Fixture() {
            final List<CompletableFuture<Void>> pending = new ArrayList<>();
            int flushes;

            protected CompletableFuture<Void> put(Event event) {
                var future = new CompletableFuture<Void>();
                pending.add(future);
                return future;
            }

            protected void flushWrites() {
                flushes++;
                pending.forEach(f -> f.complete(null));
                pending.clear();
            }
        };
        db.setProperties(props);
        db.init();
        var key = new Key(42, 1);
        for (int revision = 1; revision <= 4096; revision++) {
            assertEquals(Status.OK, db.update("events", key.external(), Event.generate(key, 1000, revision).fields()));
        }
        assertEquals(0, db.flushes);
        assertEquals(4096, db.pending.size());
        assertTrue(db.pending.stream().noneMatch(CompletableFuture::isDone));
        db.cleanup();
        assertEquals(1, db.flushes);
        assertEquals("4096", props.getProperty(WriteTracker.CONFIRMED));
    }

    @Test
    void i01RejectsTimedAndIncompleteLoads() throws Exception {
        var props = settings("I01", true);
        props.setProperty("maxexecutiontime", "600");
        var error = assertThrows(WorkloadException.class, () -> new EventWorkload().init(props));
        assertTrue(error.getMessage().contains("maxexecutiontime=0"));

        props.setProperty("maxexecutiontime", "0");
        var workload = new EventWorkload();
        workload.init(props);
        var db = new Fixture();
        db.setProperties(props);
        db.init();
        assertTrue(workload.doInsert(db, workload.initThread(props, 0, 1)));
        var incomplete = assertThrows(WorkloadException.class, workload::cleanup);
        assertTrue(incomplete.getMessage().contains("submitted=1 expected=100000"));
    }

    @Test
    void u01UsesRecordCountAndReportsUpdates(@TempDir Path dir) throws Exception {
        for (String engine : List.of("fluss", "hbase")) {
            String run = runYcsb(dir, "-t", "-P", "../conf/" + engine + ".properties",
                    "-p", "scenario=U01", "-p", "recordcount=2000");
            String mode = engine.equals("fluss") ? "async" : "sync";
            assertTrue(run.contains("[WRITE] mode=" + mode + " submitted=2000 confirmed=2000"), run);
            assertTrue(run.contains("[UPDATE], Return=OK, 2000"), run);
            assertTrue(run.contains("[UPDATE-ACK], Operations, 2000"), run);
            assertTrue(run.contains("[BENCHMARK-DONE] events_c1000"), run);
            assertFalse(run.contains("[INSERT]"), run);
            assertFalse(run.contains("fixture: create table"), run);
        }
    }

    @Test
    void u01CoversEveryKeyOnceWithUnevenWorkerPartitions() throws Exception {
        int rows = 2000;
        int threads = 7;
        var props = settings("U01", false);
        props.setProperty("recordcount", Integer.toString(rows));
        props.setProperty("operationcount", "0");
        props.setProperty("threadcount", Integer.toString(threads));
        var workload = new EventWorkload();
        workload.init(props);
        assertEquals("2000", props.getProperty("operationcount"));
        var seen = new BitSet();
        for (int worker = 0; worker < threads; worker++) {
            var db = new Fixture() {
                @Override
                protected CompletableFuture<Void> put(Event event) {
                    super.put(event);
                    int id = Math.toIntExact(event.key().uid() * 1000 + event.key().seq());
                    assertFalse(seen.get(id), "Duplicate update for " + event.key());
                    seen.set(id);
                    assertTrue(event.rev() > 0 && event.rev() <= rows);
                    return CompletableFuture.completedFuture(null);
                }
            };
            db.setProperties(props);
            db.init();
            var state = workload.initThread(props, worker, threads);
            for (int i = worker; i < rows; i += threads) {
                assertTrue(workload.doTransaction(db, state));
            }
            db.cleanup();
        }
        assertEquals(rows, seen.nextClearBit(0));
        workload.cleanup();
    }

    @Test
    void u01RejectsPartialOrTimedUpdatesAndDetectsEarlyStop() throws Exception {
        var props = settings("U01", false);
        assertThrows(WorkloadException.class, () -> new EventWorkload().init(props));
        props.setProperty("operationcount", props.getProperty("recordcount"));
        props.setProperty("maxexecutiontime", "600");
        assertThrows(WorkloadException.class, () -> new EventWorkload().init(props));
        props.setProperty("maxexecutiontime", "0");
        var workload = new EventWorkload();
        workload.init(props);
        var error = assertThrows(WorkloadException.class, workload::cleanup);
        assertTrue(error.getMessage().contains("submitted=0 expected=100000"));
    }

    @Test
    void mixedProfilesAcceptCustomReadPercentages(@TempDir Path dir) throws Exception {
        for (String id : List.of("M01", "M02")) {
            String run = runYcsb(dir, "-t", "-P", "../workloads/" + id + ".properties",
                    "-p", "mixed.read.percent=73", "-p", "operationcount=300");
            assertTrue(run.contains("[MIXED] scenario=" + id
                    + " reads=219 updates=81 completed=300 expected=300"), run);
        }
    }

    @Test
    void rejectsInvalidOrMissingProfileSettings() {
        for (String id : List.of("M01", "M02", "B04")) {
            var props = settings(id, false);
            String key = id.equals("B04") ? "lookup.batch.size" : "mixed.read.percent";
            props.remove(key);
            var failure = assertThrows(WorkloadException.class, () -> new EventWorkload().init(props));
            assertTrue(failure.getMessage().contains(key));
            for (String invalid : List.of("-1", "", "1.5", "oops", id.equals("B04") ? "0" : "101")) {
                props.setProperty(key, invalid);
                assertThrows(WorkloadException.class, () -> new EventWorkload().init(props));
            }
        }
        var prefix = settings("P01", false);
        for (String invalid : List.of("0", "-3", "not-a-number", "13")) {
            prefix.setProperty("rows.per.user", invalid);
            assertThrows(WorkloadException.class, () -> new EventWorkload().init(prefix));
        }
    }

    @Test
    void allProfilesShareTheConfiguredKeyLayout(@TempDir Path dir) throws Exception {
        for (String id : List.of("I01", "B04", "P01", "U01", "M01", "M02")) {
            String run = runYcsbWithBinding(dir, AsyncLookupFixture.class,
                    id.equals("I01") ? "-load" : "-t", "-P", "../workloads/" + id + ".properties",
                    "-p", "rows.per.user=20", "-p", "recordcount=2000", "-p", "maxexecutiontime=0",
                    "-p", "operationcount=" + (id.equals("U01") ? 2000 : 100),
                    "-p", "lookup.batch.size=7");
            assertTrue(run.contains("[BENCHMARK-DONE] events_c20"), run);
            if (id.equals("B04")) {
                assertTrue(run.contains("size=7 batches=100 keys=700"), run);
            } else if (id.equals("P01")) {
                assertTrue(run.contains("[SCAN-ROWS] received=680 returned=680"), run);
            } else if (Scenario.valueOf(id).countedMix()) {
                int reads = Integer.parseInt(readProfile(id).getProperty("mixed.read.percent"));
                assertTrue(run.contains("[MIXED] scenario=" + id + " reads=" + reads
                        + " updates=" + (100 - reads) + " completed=100 expected=100"), run);
            }
        }
    }

    @Test
    void firstWaveMixesCountSuccessfulReadsAndAcknowledgedUpdates(@TempDir Path dir) throws Exception {
        // Three YCSB workers split 2,000 operations unevenly. Acks must not count twice.
        for (String scenario : List.of("M01", "M02")) {
            int updates = scenario.equals("M01") ? 100 : 1000;
            for (String engine : List.of("fluss", "hbase")) {
                var binding = engine.equals("fluss") ? AsyncLookupFixture.class : Fixture.class;
                String run = runYcsbWithBinding(dir, binding, "-t", "-P", "../conf/" + engine + ".properties",
                        "-P", "../workloads/" + scenario + ".properties", "-p", "recordcount=2000",
                        "-p", "operationcount=0", "-p", "mixed.read.percent=" + (scenario.equals("M01") ? 95 : 50));
                String mode = engine.equals("fluss") ? "async" : "sync";
                assertEquals(2000 - updates, value(run, "[READ], Return=OK, "));
                assertFalse(run.contains("[BATCH-READ]"), run);
                double runtime = value(run, "[OVERALL], RunTime(ms), ");
                assertEquals(2_000_000 / runtime, value(run, "[OVERALL], Throughput(ops/sec), "), 0.001);
                if (engine.equals("fluss")) {
                    assertEquals(2000 - updates, value(run, "[READ-ACK], Operations, "));
                    assertEquals((2000 - updates) * 1000 / runtime,
                            value(run, "[READ-ACK], Throughput(rows/sec), "), 0.001);
                    assertTrue(run.contains("[READ-ACK], 99thPercentileLatency(us)"), run);
                } else {
                    assertFalse(run.contains("[READ-ACK]"), run);
                }
                assertEquals(updates, value(run, "[UPDATE], Return=OK, "));
                assertEquals(updates, value(run, "[UPDATE-ACK], Operations, "));
                assertTrue(run.contains("[WRITE] mode=" + mode + " submitted=" + updates
                        + " confirmed=" + updates), run);
                assertTrue(run.contains("[MIXED] scenario=" + scenario + " reads=" + (2000 - updates)
                        + " updates=" + updates + " completed=2000 expected=2000"), run);
                assertTrue(run.contains("[BENCHMARK-DONE] events_c1000"), run);
                assertFalse(run.contains("Maximum time elapsed"), run);
            }
        }
    }

    @Test
    void asyncLookupsPreserveReadAndWriteOrderWithUnevenWorkerPartitions() throws Exception {
        for (String scenario : List.of("M01", "M02")) {
            assertEquals(mixedTrace(scenario, false), mixedTrace(scenario, true));
        }
    }

    private static List<String> mixedTrace(String scenario, boolean async) throws Exception {
        var props = settings(scenario, false);
        props.setProperty("threadcount", "7");
        props.setProperty("operationcount", "2017");
        // Old deployed overrides must not re-enable worker-side buffering.
        props.setProperty("mixed.lookup.batch.size", "500");
        var workload = new EventWorkload();
        workload.init(props);
        var trace = new ArrayList<String>();
        for (int worker = 0; worker < 7; worker++) {
            var db = new AsyncLookupFixture() {
                @Override
                protected Function<Key, CompletableFuture<Event>> asyncLookup() {
                    return async ? super.asyncLookup() : null;
                }

                @Override
                protected Event get(Key key) {
                    trace.add("read " + key.external());
                    return super.get(key);
                }

                @Override
                protected List<Event> getBatch(List<Key> keys) {
                    throw new AssertionError("Mixed reads must be submitted individually");
                }

                @Override
                protected CompletableFuture<Void> put(Event event) {
                    trace.add(event.key().external() + "@" + event.rev());
                    return super.put(event);
                }
            };
            db.setProperties(props);
            db.init();
            var cursor = workload.initThread(props, worker, 7);
            for (int i = worker; i < 2017; i += 7) {
                assertTrue(workload.doTransaction(db, cursor));
            }
            db.cleanup();
        }
        workload.cleanup();
        assertEquals(2017, trace.size());
        return trace;
    }

    @Test
    void asyncReadRejectsCorruptSampleAtCleanup() throws Exception {
        var props = settings("M01", false);
        var workload = new EventWorkload();
        workload.init(props);
        var db = new AsyncLookupFixture() {
            int lookups;

            @Override
            protected Event get(Key key) {
                lookups++;
                return super.get(key);
            }
        };
        db.setProperties(props);
        db.init();
        db.corrupt = true;
        var state = workload.initThread(props, 0, 1);
        for (int i = 0; i < 100 && db.lookups == 0; i++) {
            assertTrue(workload.doTransaction(db, state));
        }
        assertEquals(1, db.lookups);
        var failure = assertThrows(site.ycsb.DBException.class, db::cleanup);
        assertTrue(failure.getCause().getCause().getMessage().contains("Invalid content"));
        assertThrows(WorkloadException.class, workload::cleanup);
    }

    @Test
    void mixedOperationBudgetIsIndependentOfKeySpaceAndCanEndMidBlock(@TempDir Path dir) throws Exception {
        for (int count : List.of(101, 2017)) {
            String run = runYcsb(dir, "-t", "-P", "../workloads/M02.properties", "-p", "mixed.read.percent=50", "-p", "recordcount=1000",
                    "-p", "operationcount=" + count, "-p", "write.mode=async");
            assertEquals(count, value(run, "[READ], Return=OK, ") + value(run, "[UPDATE-ACK], Operations, "));
            assertTrue(run.contains("completed=" + count + " expected=" + count), run);
            assertTrue(run.contains("[BENCHMARK-DONE]"), run);
        }
    }

    @Test
    void countedMixesRejectTimeLimitsAndIncompleteRuns() throws Exception {
        for (String scenario : List.of("M01", "M02")) {
            var props = settings(scenario, false);
            props.setProperty("maxexecutiontime", "600");
            var error = assertThrows(WorkloadException.class, () -> new EventWorkload().init(props));
            assertTrue(error.getMessage().contains("maxexecutiontime=0"));
            props.setProperty("maxexecutiontime", "0");
            props.setProperty("operationcount", "0");
            var workload = new EventWorkload();
            workload.init(props);
            assertEquals("100000", props.getProperty("operationcount"));
            var db = new Fixture();
            db.setProperties(props);
            db.init();
            var cursor = workload.initThread(props, 0, 1);
            for (int i = 0; i < 100; i++) {
                assertTrue(workload.doTransaction(db, cursor));
            }
            db.cleanup();
            var incomplete = assertThrows(WorkloadException.class, workload::cleanup);
            assertTrue(incomplete.getMessage().contains("completed=100 expected=100000"));
        }
    }

    @Test
    void mixedRunRejectsAnAsyncFailureAfterAllRequestsWereIssued() throws Exception {
        var props = settings("M01", false);
        props.setProperty("write.mode", "async");
        var workload = new EventWorkload();
        workload.init(props);
        var db = new FailingFlushFixture();
        db.setProperties(props);
        db.init();
        var cursor = workload.initThread(props, 0, 1);
        for (int i = 0; i < 100; i++) {
            assertTrue(workload.doTransaction(db, cursor));
        }
        assertThrows(site.ycsb.DBException.class, db::cleanup);
        var failure = assertThrows(WorkloadException.class, workload::cleanup);
        assertTrue(failure.getMessage().contains("submitted=5"));
        assertTrue(failure.getMessage().contains("confirmed=0"));
    }

    @Test
    void timedBatchGetKeepsIssuingBatches(@TempDir Path dir) throws Exception {
        String run = runYcsb(dir, "-t", "-P", "../workloads/B04.properties",
                "-p", "lookup.batch.size=500", "-p", "operationcount=0",
                "-p", "maxexecutiontime=1", "-target", "60");
        var stats = Pattern.compile("scenario=B04 size=500 batches=(\\d+) keys=(\\d+)").matcher(run);
        assertTrue(stats.find(), run);
        long batches = Long.parseLong(stats.group(1));
        assertTrue(batches > 3, run); // More than one batch per worker on average.
        assertEquals(batches * 500, Long.parseLong(stats.group(2)), run);
        assertTrue(run.contains("[READ], Return=OK, " + batches), run);
    }

    @Test
    void p01ReportsCompletedPrefixesAndAllRowsThroughYcsb(@TempDir Path dir) throws Exception {
        String run = runYcsbWithBinding(dir, AsyncLookupFixture.class, "-t", "-p", "scenario=P01",
                "-p", "operationcount=9");
        assertTrue(run.contains("[SCAN], Return=OK, 9"), run);
        assertEquals(9, value(run, "[SCAN-ACK], Operations, "), run);
        assertTrue(run.contains("[SCAN-ACK], 99thPercentileLatency(us)"), run);
        assertEquals(3, run.lines().filter("[SCAN-ROWS] received=3000 returned=3000"::equals).count(), run);
        assertTrue(run.contains("[BENCHMARK-DONE]"), run);

        String sync = runYcsb(dir, "-t", "-p", "scenario=P01", "-p", "operationcount=3");
        assertTrue(sync.contains("[SCAN], Return=OK, 3"), sync);
        assertFalse(sync.contains("[SCAN-ACK]"), sync);
        String p02 = runYcsbWithBinding(dir, AsyncLookupFixture.class, "-t", "-p", "scenario=P02",
                "-p", "operationcount=3");
        assertTrue(p02.contains("[SCAN], Return=OK, 3"), p02);
        assertFalse(p02.contains("[SCAN-ACK]"), p02);
    }

    @Test
    void streamedBatchReportsOneCompletionPerKeyAndOnePerBusinessRequest(@TempDir Path dir) throws Exception {
        String run = runYcsbWithBinding(dir, AsyncLookupFixture.class, "-t", "-P", "../workloads/B04.properties",
                "-p", "lookup.batch.size=500",
                "-p", "operationcount=11", "-p", "maxexecutiontime=0");
        assertEquals(11, value(run, "[READ], Return=OK, "));
        assertEquals(11, value(run, "[BATCH-ACK], Operations, "));
        assertEquals(5500, value(run, "[READ-ACK], Operations, "));
        assertTrue(run.contains("[BATCH-READ] scenario=B04 size=500 batches=11 keys=5500"), run);
        assertTrue(run.contains("[BENCHMARK-DONE]"), run);
    }

    @Test
    void firstKeyIsAvailableBeforeTheRestOfTheRequestIsDrawn() throws Exception {
        var rng = new Random(42) {
            int calls;

            @Override
            protected int next(int bits) {
                calls++;
                return super.next(bits);
            }
        };
        var keys = BatchLookup.from(Scenario.B04, 100, settings("B04", false)).draw(rng).iterator();
        assertEquals(0, rng.calls);
        assertNotNull(keys.next());
        assertTrue(rng.calls > 0 && rng.calls < 500);
    }

    @Test
    void deterministicDistinctBatchKeysAndUserLocality() throws Exception {
        int[] sizes = {10, 50, 100, 500, 1000, 100, 100};
        for (int i = 0; i < sizes.length; i++) {
            Scenario scenario = Scenario.valueOf("B0" + (i + 1));
            var batch = BatchLookup.from(scenario, 100, settings(scenario.name(), false));
            List<Key> keys = batch.draw(new Random(42)).toList();
            assertEquals(keys, batch.draw(new Random(42)).toList());
            assertEquals(sizes[i], keys.size());
            assertEquals(sizes[i], keys.stream().distinct().count());
            assertTrue(keys.stream().allMatch(k -> k.uid() < 100 && k.seq() < 1000));
            long uids = keys.stream().map(Key::uid).distinct().count();
            if (scenario == Scenario.B06) {
                assertEquals(1, uids);
            } else if (scenario == Scenario.B07) {
                assertEquals(sizes[i], uids);
            }
        }
    }

    @Test
    void impossibleBatchSizesFailBeforeRunning() {
        for (String invalid : List.of("0", "-1", "abc", "1001")) {
            var props = settings("B06", false);
            props.setProperty("lookup.batch.size", invalid);
            assertThrows(WorkloadException.class, () -> new EventWorkload().init(props));
        }
        var props = settings("B07", false);
        props.setProperty("lookup.batch.size", "101");
        assertThrows(WorkloadException.class, () -> new EventWorkload().init(props));
    }

    @Test
    void batchRejectsMissingMisorderedAndCorruptedRows() throws Exception {
        var props = settings("B01", false);
        var workload = new EventWorkload();
        workload.init(props);
        var db = new Fixture() {
            @Override
            protected List<Event> getBatch(List<Key> keys) {
                if (keys.size() == 2) {
                    return List.of(get(keys.get(1)), get(keys.get(0)));
                }
                return super.getBatch(keys);
            }
        };
        db.setProperties(props);
        db.init();
        assertEquals(Status.NOT_FOUND, db.read("events_c1000", "1:1,100:2,3:3", null, new HashMap<>()));
        assertEquals(Status.UNEXPECTED_STATE, db.read("events_c1000", "1:1,2:2", null, new HashMap<>()));
        db.corrupt = true;
        assertFalse(workload.doTransaction(db, workload.initThread(props, 0, 1)));
        assertTrue(workload.isStopRequested());
    }

    @Test
    void ycsbLoadAndMixedRunUseNativeMeasurements(@TempDir Path dir) throws Exception {
        String load = runYcsb(dir, "-load", "-p", "insertcount=101");
        assertEquals(1, load.lines().filter("fixture: create table"::equals).count());
        assertTrue(load.contains("[INSERT], Return=OK, 101"), load);

        String run = runYcsb(dir, "-t", "-p", "scenario=M04", "-p", "operationcount=200", "-target", "2000");
        assertTrue(run.contains("[READ], Return=OK, 160"), run);
        assertTrue(run.contains("[UPDATE], Return=OK, 30"), run);
        assertTrue(run.contains("[SCAN], Return=OK, 10"), run);
        assertTrue(run.contains("[Intended-READ], Operations, 160"), run);
        assertTrue(run.contains("[SCAN], 99thPercentileLatency(us)"), run);
        assertTrue(run.contains("[OVERALL], Throughput(ops/sec)"), run);

        String scan = runYcsb(dir, "-t", "-p", "scenario=L01", "-p", "operationcount=7");
        assertTrue(scan.contains("[SCAN], Return=OK, 7"), scan);
        assertTrue(scan.contains("[SCAN-ROWS] received=30 returned=30"), scan);
    }

    private static String runYcsb(Path dir, String... args) throws Exception {
        return runYcsbWithBinding(dir, Fixture.class, args);
    }

    private static String runYcsbWithBinding(Path dir, Class<? extends EventDB> binding, String... args) throws Exception {
        var cmd = new ArrayList<>(List.of(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-cp", System.getProperty("java.class.path"), "site.ycsb.Client", "-threads", "3",
                "-db", binding.getName(), "-P", "../workloads/events", "-p", "recordcount=100000",
                "-p", "rows.per.user=1000", "-p", "verifypercent=100"));
        cmd.addAll(List.of(args));
        Path log = dir.resolve("ycsb.log");
        Process process = new ProcessBuilder(cmd).redirectErrorStream(true).redirectOutput(log.toFile()).start();
        try {
            assertTrue(process.waitFor(20, TimeUnit.SECONDS));
            String output = Files.readString(log);
            assertEquals(0, process.exitValue(), output);
            assertFalse(output.contains("[BENCHMARK-ERROR]"), output);
            return output;
        } finally {
            process.destroyForcibly();
        }
    }

    @Test
    void loadPartitionsAreDisjointAndComplete() throws Exception {
        var props = settings("P03", true);
        props.setProperty("recordcount", "1000");
        var workload = new EventWorkload();
        workload.init(props);
        assertEquals("events_c10", props.getProperty("table"));
        var seen = new BitSet();
        for (int id = 0; id < 7; id++) {
            var db = new Fixture();
            db.setProperties(props);
            db.init();
            Object state = workload.initThread(props, id, 7);
            for (int i = id; i < 1000; i += 7) {
                assertTrue(workload.doInsert(db, state));
            }
            for (Key key : db.writes) {
                seen.set((int) key.uid() * 10 + key.seq());
            }
        }
        assertEquals(1000, seen.nextClearBit(0));
    }

    @Test
    void readAndMixedScenariosUseTheDbInterface() throws Exception {
        for (Scenario op : Scenario.values()) {
            if (op.write()) {
                continue;
            }
            var props = settings(op.name(), false);
            var workload = new EventWorkload();
            workload.init(props);
            var db = new Fixture();
            db.setProperties(props);
            db.init();
            Object state = workload.initThread(props, 0, 1);
            for (int i = 0; i < (op.mixed() ? 100 : 1); i++) {
                assertTrue(workload.doTransaction(db, state), op.name());
            }
            db.cleanup();
        }
    }

    @Test
    void unexpectedMissAndCorruptedPayloadAreRejected() throws Exception {
        var props = settings("G01", false);
        var workload = new EventWorkload();
        workload.init(props);
        var db = new Fixture();
        db.setProperties(props);
        db.init();
        assertEquals(Status.NOT_FOUND, db.read("events_c1000", "200:1", null, new HashMap<>()));
        db.corrupt = true;
        var state = workload.initThread(props, 0, 1);
        assertFalse(workload.doTransaction(db, state));
        assertTrue(workload.isStopRequested());
    }
}
