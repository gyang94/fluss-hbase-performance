package benchmark.fluss;

import benchmark.core.Event;
import benchmark.core.EventWorkload;
import benchmark.core.Key;
import benchmark.core.Query;
import benchmark.core.Scenario;

import org.apache.fluss.client.lookup.LookupResult;
import org.apache.fluss.client.lookup.Lookuper;
import org.apache.fluss.client.table.writer.DeleteResult;
import org.apache.fluss.client.table.writer.UpsertResult;
import org.apache.fluss.client.table.writer.UpsertWriter;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.row.InternalRow;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import site.ycsb.DBException;
import site.ycsb.Status;
import site.ycsb.measurements.Measurements;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.junit.jupiter.api.Assertions.*;

class FlussBindingTest {
    @BeforeAll
    static void measurements() {
        Measurements.setProperties(new Properties());
    }

    private static FlussBinding worker(UpsertWriter writer, String mode) {
        var props = new Properties();
        props.setProperty("scenario", "I01");
        props.setProperty("dotransactions", "false");
        if (mode != null) {
            props.setProperty("write.mode", mode);
        }
        var db = new FlussBinding(writer);
        db.setProperties(props);
        db.init();
        return db;
    }

    private static Status insert(FlussBinding db, int seq) {
        var key = new Key(42, seq);
        return db.insert("events", key.external(), Event.generate(key, 1000, 0).fields());
    }

    private static class DeferredWriter implements UpsertWriter {
        final List<CompletableFuture<UpsertResult>> pending = new ArrayList<>();
        int flushes;

        @Override
        public CompletableFuture<UpsertResult> upsert(InternalRow row) {
            var future = new CompletableFuture<UpsertResult>();
            pending.add(future);
            return future;
        }

        @Override
        public CompletableFuture<DeleteResult> delete(InternalRow row) {
            throw new AssertionError("Unexpected delete");
        }

        @Override
        public void flush() {
            flushes++;
            pending.forEach(future -> future.complete(UpsertResult.empty()));
        }
    }

    @Test
    @Timeout(5)
    void syncUpsertWaitsForConfirmation() throws Exception {
        var submitted = new CountDownLatch(1);
        var writer = new DeferredWriter() {
            public CompletableFuture<UpsertResult> upsert(InternalRow row) {
                var future = super.upsert(row);
                submitted.countDown();
                return future;
            }
        };
        var db = worker(writer, "sync");
        var result = CompletableFuture.supplyAsync(() -> insert(db, 1));
        submitted.await();
        assertFalse(result.isDone());
        writer.pending.get(0).complete(UpsertResult.empty());
        assertEquals(Status.OK, result.get());
        db.cleanup();
    }

    @Test
    @Timeout(5)
    void defaultUpsertsGoStraightToClientAndFlushOnlyAtCleanup() throws Exception {
        var writer = new DeferredWriter();
        var db = worker(writer, null);
        assertEquals("async", db.getProperties().getProperty("write.mode"));
        assertEquals(Status.OK, insert(db, 1));
        assertEquals(1, writer.pending.size());
        assertEquals(Status.OK, insert(db, 2));
        assertEquals(2, writer.pending.size());
        assertTrue(writer.pending.stream().noneMatch(CompletableFuture::isDone));
        assertEquals(0, writer.flushes);

        db.cleanup();
        assertEquals(1, writer.flushes);
        assertTrue(writer.pending.stream().allMatch(CompletableFuture::isDone));
    }

    @Test
    @Timeout(5)
    void firstAsyncFailureStopsFurtherWritesAndStillFlushes() {
        var writer = new DeferredWriter();
        var db = worker(writer, "async");
        assertEquals(Status.OK, insert(db, 1));
        assertEquals(Status.OK, insert(db, 2));
        var failure = new IllegalStateException("write failed");
        writer.pending.get(1).completeExceptionally(failure);
        writer.pending.get(0).completeExceptionally(new IllegalStateException("another failure"));

        assertEquals(Status.ERROR, insert(db, 3));
        assertEquals(2, writer.pending.size());
        assertSame(failure, assertThrows(DBException.class, db::cleanup).getCause().getCause());
        assertEquals(1, writer.flushes);
    }

    @Test
    @Timeout(5)
    void failureDuringFinalFlushFailsCleanup() {
        var failure = new IllegalStateException("last write failed");
        var db = worker(new DeferredWriter() {
            @Override
            public void flush() {
                pending.get(0).completeExceptionally(failure);
            }
        }, "async");
        assertEquals(Status.OK, insert(db, 1));
        var error = assertThrows(DBException.class, db::cleanup);
        assertSame(failure, error.getCause().getCause());
    }

    @Test
    void onlyStandaloneG01DefaultsToOneKeyPerLookupBatch() {
        var props = new Properties();
        props.setProperty("bootstrap.servers", "example:9123");
        var batchSize = ConfigOptions.CLIENT_LOOKUP_MAX_BATCH_SIZE;
        for (var scenario : Scenario.values()) {
            props.setProperty("scenario", scenario.name());
            var config = FlussBinding.clientConfig(props);
            if (scenario == Scenario.G01) {
                assertEquals(1, config.get(batchSize));
            } else {
                assertFalse(config.containsKey(batchSize.key()), scenario.name());
            }
        }
        props.setProperty("scenario", "G01");
        props.setProperty("dotransactions", "false");
        assertFalse(FlussBinding.clientConfig(props).containsKey(batchSize.key()));
    }

    @Test
    void explicitLookupBatchSizeOverridesG01Default() {
        var props = new Properties();
        props.setProperty("bootstrap.servers", "example:9123");
        props.setProperty("scenario", "G01");
        props.setProperty("client.lookup.max-batch-size", "16");
        assertEquals(16, FlussBinding.clientConfig(props).get(ConfigOptions.CLIENT_LOOKUP_MAX_BATCH_SIZE));
    }

    @Test
    @Timeout(10)
    void mixedLookupsSubmitImmediatelyAndDrainOutOfOrderBeforeCleanup() throws Exception {
        for (String scenario : List.of("M01", "M02")) {
            var props = new Properties();
            props.setProperty("scenario", scenario);
            props.setProperty("mixed.read.percent", scenario.equals("M01") ? "95" : "50");
            props.setProperty("recordcount", "1000");
            props.setProperty("operationcount", "100");
            props.setProperty("verifypercent", "100");
            var workload = new EventWorkload();
            workload.init(props);
            var flushed = new CountDownLatch(1);
            var writer = new DeferredWriter() {
                @Override
                public void flush() {
                    super.flush();
                    flushed.countDown();
                }
            };
            var lookups = new ArrayList<CompletableFuture<LookupResult>>();
            var replies = new ArrayList<LookupResult>();
            var db = new FlussBinding(writer, row -> {
                var key = new Key(row.getLong(0), row.getInt(1));
                replies.add(new LookupResult(FlussBinding.encode(Event.generate(key, 1000, 0))));
                var pending = new CompletableFuture<LookupResult>();
                lookups.add(pending);
                return pending;
            });
            db.setProperties(props);
            db.init();
            var cursor = workload.initThread(props, 0, 1);
            for (int i = 1; i <= 100; i++) {
                assertTrue(workload.doTransaction(db, cursor));
                assertEquals(i, lookups.size() + writer.pending.size());
            }
            assertEquals(scenario.equals("M01") ? 95 : 50, lookups.size());
            assertTrue(lookups.stream().noneMatch(CompletableFuture::isDone));
            var cleanup = new FutureTask<Void>(() -> {
                db.cleanup();
                return null;
            });
            new Thread(cleanup).start();
            try {
                assertTrue(flushed.await(2, TimeUnit.SECONDS));
                for (int i = lookups.size() - 1; i > 0; i--) {
                    lookups.get(i).complete(replies.get(i));
                }
                assertFalse(cleanup.isDone());
            } finally {
                lookups.get(0).complete(replies.get(0));
            }
            cleanup.get(2, TimeUnit.SECONDS);
            workload.cleanup();
        }
    }

    @Test
    void missingWrongAndFailedMixedLookupsFailTheWorker() {
        var wrong = FlussBinding.encode(Event.generate(new Key(1, 2), 1000, 0));
        for (var result : List.of(CompletableFuture.completedFuture(new LookupResult(List.of())),
                CompletableFuture.completedFuture(new LookupResult(wrong)),
                CompletableFuture.<LookupResult>failedFuture(new IllegalStateException("lookup failed")))) {
            var props = new Properties();
            props.setProperty("scenario", "M01");
            var db = new FlussBinding(new DeferredWriter(), key -> result);
            db.setProperties(props);
            db.init();
            assertEquals(Status.OK, db.read("events", "1:1", null, new HashMap<>()));
            assertEquals(Status.ERROR, db.read("events", "1:3", null, new HashMap<>()));
            assertThrows(DBException.class, db::cleanup);
        }
    }

    @Test
    void firstWaveBatchGetAndPrefixScanInheritClientDefaults() throws Exception {
        for (String workload : List.of("B04.properties", "P01.properties")) {
            var props = new Properties();
            for (String file : List.of("workloads/events", "conf/fluss.properties", "workloads/" + workload)) {
                try (var input = Files.newInputStream(Path.of("..", file))) {
                    props.load(input);
                }
            }
            props.setProperty("bootstrap.servers", "example:9123");
            boolean batch = workload.equals("B04.properties");
            assertEquals(batch ? "B04" : "P01", props.getProperty("scenario"));
            assertEquals(batch, props.containsKey("lookup.batch.size"));
            var config = FlussBinding.clientConfig(props);
            for (var option : List.of(ConfigOptions.CLIENT_LOOKUP_MAX_BATCH_SIZE,
                    ConfigOptions.CLIENT_LOOKUP_MAX_INFLIGHT_SIZE, ConfigOptions.CLIENT_LOOKUP_QUEUE_SIZE,
                    ConfigOptions.CLIENT_LOOKUP_BATCH_TIMEOUT)) {
                assertFalse(config.containsKey(option.key()), workload + " overrides " + option.key());
            }
            assertFalse(config.containsKey(ConfigOptions.CLIENT_WRITER_ACKS.key()));
            assertFalse(config.containsKey("lookup.batch.size"));
        }
    }

    @Test
    void rejectsInvalidClientBatchSettings() {
        var props = new Properties();
        props.setProperty("bootstrap.servers", "example:9123");
        props.setProperty("client.lookup.max-batch-size", "0");
        assertThrows(IllegalArgumentException.class, () -> FlussBinding.clientConfig(props));
        props.setProperty("client.lookup.max-batch-size", "1");
        props.setProperty("client.lookup.batch-timeout", "0 ms");
        assertThrows(IllegalArgumentException.class, () -> FlussBinding.clientConfig(props));
    }

    @Test
    void successiveBatchesCanBeInFlightTogetherAndFinishInReverseOrder() throws Exception {
        var props = new Properties();
        props.setProperty("scenario", "B04");
        props.setProperty("lookup.batch.size", "500");
        props.setProperty("recordcount", "1000");
        props.setProperty("operationcount", "2");
        props.setProperty("verifypercent", "100");
        var workload = new EventWorkload();
        workload.init(props);
        var keys = new ArrayList<Key>();
        var pending = new ArrayList<CompletableFuture<LookupResult>>();
        var db = new FlussBinding(null, row -> {
            keys.add(new Key(row.getLong(0), row.getInt(1)));
            var result = new CompletableFuture<LookupResult>();
            pending.add(result);
            return result;
        });
        db.setProperties(props);
        db.init();
        var cursor = workload.initThread(props, 0, 1);
        assertTimeoutPreemptively(Duration.ofSeconds(3), () -> {
            assertTrue(workload.doTransaction(db, cursor));
            assertEquals(500, pending.size());
            assertTrue(workload.doTransaction(db, cursor));
            assertEquals(1000, pending.size());
        });
        assertTrue(pending.stream().noneMatch(CompletableFuture::isDone));
        for (int i = pending.size() - 1; i >= 0; i--) {
            var event = Event.generate(keys.get(i), 1000, 0);
            pending.get(i).complete(new LookupResult(FlussBinding.encode(event)));
        }
        db.cleanup();
        workload.cleanup();
    }

    @Test
    void lateBatchLookupErrorsInvalidateTheRun() throws Exception {
        for (boolean missing : List.of(true, false)) {
            var props = new Properties();
            props.setProperty("scenario", "B01");
            props.setProperty("recordcount", "1000");
            props.setProperty("operationcount", "1");
            var workload = new EventWorkload();
            workload.init(props);
            var last = new CompletableFuture<LookupResult>();
            var db = new FlussBinding(null, new Lookuper() {
                int count;

                public CompletableFuture<LookupResult> lookup(InternalRow row) {
                    var key = new Key(row.getLong(0), row.getInt(1));
                    var event = FlussBinding.encode(Event.generate(key, 1000, 0));
                    return ++count == 10 ? last : CompletableFuture.completedFuture(new LookupResult(event));
                }
            });
            db.setProperties(props);
            db.init();
            assertTrue(workload.doTransaction(db, workload.initThread(props, 0, 1)));
            if (missing) {
                last.complete(new LookupResult(List.of()));
            } else {
                last.completeExceptionally(new IllegalStateException("lookup failure"));
            }
            assertThrows(DBException.class, db::cleanup);
            assertThrows(site.ycsb.WorkloadException.class, workload::cleanup);
        }
    }

    @Test
    void p01SubmitsEachUidImmediatelyAndDrainsOutOfOrder() throws Exception {
        var props = new Properties();
        props.setProperty("scenario", "P01");
        props.setProperty("recordcount", "2000");
        props.setProperty("operationcount", "4");
        props.setProperty("verifypercent", "100");
        var workload = new EventWorkload();
        workload.init(props);
        var uids = new ArrayList<Long>();
        var replies = new ArrayList<CompletableFuture<LookupResult>>();
        var db = new FlussBinding(row -> {
            assertEquals(1, row.getFieldCount());
            uids.add(row.getLong(0));
            var reply = new CompletableFuture<LookupResult>();
            replies.add(reply);
            return reply;
        });
        db.setProperties(props);
        db.init();
        var cursor = workload.initThread(props, 0, 1);
        assertTimeoutPreemptively(Duration.ofSeconds(3), () -> {
            for (int i = 1; i <= 4; i++) {
                assertTrue(workload.doTransaction(db, cursor));
                assertEquals(i, replies.size()); // Repeated uids also get a separate lookup.
            }
        });
        assertTrue(replies.stream().noneMatch(CompletableFuture::isDone));
        for (int i = replies.size() - 1; i > 0; i--) {
            replies.get(i).complete(new LookupResult(prefixRows(uids.get(i))));
        }
        var closing = new CountDownLatch(1);
        var cleanup = new FutureTask<Void>(() -> {
            closing.countDown();
            db.cleanup();
            return null;
        });
        new Thread(cleanup).start();
        try {
            assertTrue(closing.await(2, TimeUnit.SECONDS));
            assertThrows(TimeoutException.class, () -> cleanup.get(100, TimeUnit.MILLISECONDS));
        } finally {
            replies.get(0).complete(new LookupResult(prefixRows(uids.get(0))));
        }
        cleanup.get(2, TimeUnit.SECONDS);
        workload.cleanup();
    }

    private static List<InternalRow> prefixRows(long uid) {
        List<InternalRow> rows = new ArrayList<>();
        for (int seq = 999; seq >= 0; seq--) {
            rows.add(FlussBinding.encode(Event.generate(new Key(uid, seq), 1000, 0)));
        }
        return rows;
    }

    @Test
    void p01RejectsInvalidResultsAndFailedFuturesEvenAtCleanup() throws Exception {
        for (String problem : List.of("missing", "duplicate", "wrong uid", "out of range", "payload", "failure")) {
            var props = new Properties();
            props.setProperty("scenario", "P01");
            props.setProperty("recordcount", "1000");
            props.setProperty("operationcount", "1");
            props.setProperty("verifypercent", problem.equals("payload") ? "100" : "0");
            var workload = new EventWorkload();
            workload.init(props);
            var pending = new CompletableFuture<LookupResult>();
            var db = new FlussBinding(row -> pending);
            db.setProperties(props);
            db.init();
            assertTrue(workload.doTransaction(db, workload.initThread(props, 0, 1)));
            var rows = prefixRows(0);
            switch (problem) {
                case "missing" -> rows.remove(0);
                case "duplicate" -> rows.set(0, rows.get(1));
                case "wrong uid" -> rows.set(0, FlussBinding.encode(Event.generate(new Key(1, 999), 1000, 0)));
                case "out of range" -> rows.set(0, FlussBinding.encode(Event.generate(new Key(0, 1000), 1000, 0)));
                case "payload" -> rows.get(0).getBytes(5)[0] ^= 1;
                case "failure" -> pending.completeExceptionally(new IllegalStateException("prefix failed"));
            }
            if (!pending.isDone()) {
                pending.complete(new LookupResult(rows));
            }
            assertThrows(DBException.class, db::cleanup, problem);
            assertThrows(site.ycsb.WorkloadException.class, workload::cleanup, problem);
        }
    }

    @Test
    void prefixReadsUseOneUidAndDecodeTheNativeResponseOnDemand() throws Exception {
        for (Scenario scenario : List.of(Scenario.P01, Scenario.P02, Scenario.P03)) {
            var query = Query.of(scenario, 42, 0);
            var calls = new ArrayList<Long>();
            var nativeRows = new java.util.AbstractList<InternalRow>() {
                int reads;

                public InternalRow get(int index) {
                    reads++;
                    var event = Event.generate(new Key(42, index), scenario.width(), 0);
                    return FlussBinding.encode(event);
                }

                public int size() {
                    return scenario.width();
                }
            };
            Lookuper lookup = key -> {
                calls.add(key.getLong(0));
                return CompletableFuture.completedFuture(new LookupResult(nativeRows));
            };
            var result = scenario == Scenario.P01
                    ? new FlussBinding(lookup).asyncPrefixLookup().apply(query.start()).join()
                    : FlussBinding.readPrefixes(query, lookup).rows();
            assertEquals(List.of(42L), calls);
            assertEquals(0, nativeRows.reads);
            query.verify(result);
            assertEquals(scenario.width(), nativeRows.reads);
        }
    }

    @Test
    void descriptorUsesCompositeKeyAndUidDistribution() {
        var descriptor = FlussBinding.descriptor(new Properties());
        assertEquals(List.of("uid", "seq"), descriptor.getSchema().getPrimaryKeyColumnNames());
        assertEquals(List.of("uid"), descriptor.getBucketKeys());
        assertEquals(90, descriptor.getTableDistribution().orElseThrow().getBucketCount().orElseThrow());
        assertFalse(descriptor.getProperties().containsKey(ConfigOptions.TABLE_REPLICATION_FACTOR.key()));
        assertFalse(descriptor.getProperties().containsKey("table.changelog.image"));
        assertFalse(descriptor.getProperties().containsKey("table.log.format"));
        assertFalse(descriptor.getProperties().containsKey("table.kv.format"));
    }

    @Test
    void defaultLoadConfigurationCreatesWalAndCompactedTables() throws Exception {
        var props = new Properties();
        try (var input = Files.newInputStream(Path.of("..", "conf", "fluss.properties"))) {
            props.load(input);
        }
        var options = FlussBinding.descriptor(props).getProperties();
        assertEquals("WAL", options.get("table.changelog.image"));
        assertEquals("COMPACTED", options.get("table.log.format"));
        assertEquals("COMPACTED", options.get("table.kv.format"));
    }

    @Test
    void walAndCompactedChangeOnlySelectedTableOptions() {
        var props = new Properties();
        props.setProperty("bootstrap.servers", "example:9123");
        var defaults = FlussBinding.descriptor(props);
        var client = FlussBinding.clientConfig(props).toMap();
        var expected = new HashMap<>(defaults.getProperties());
        props.setProperty("table.changelog.image", "WAL");
        expected.put("table.changelog.image", "WAL");
        assertEquals(expected, FlussBinding.descriptor(props).getProperties());
        props.setProperty("table.log.format", "COMPACTED");
        props.setProperty("table.kv.format", "COMPACTED");
        expected.put("table.log.format", "COMPACTED");
        expected.put("table.kv.format", "COMPACTED");
        var compacted = FlussBinding.descriptor(props);
        assertEquals(expected, compacted.getProperties());
        assertEquals(defaults.getSchema(), compacted.getSchema());
        assertEquals(defaults.getTableDistribution(), compacted.getTableDistribution());
        assertEquals(client, FlussBinding.clientConfig(props).toMap());
    }

    @Test
    void invalidTableOptionsAreRejectedBeforeCreation() {
        for (var key : List.of("table.changelog.image", "table.log.format", "table.kv.format")) {
            var props = new Properties();
            props.setProperty(key, "INVALID");
            assertThrows(IllegalArgumentException.class, () -> FlussBinding.descriptor(props));
        }
    }

    @Test
    void fullRowRoundTrip() {
        Event event = Event.generate(new Key(42, 200), 1000, 19);
        Event actual = FlussBinding.decode(FlussBinding.encode(event));
        assertEquals(event.key(), actual.key());
        assertEquals(event.rev(), actual.rev());
        actual.verify(1000);
    }

    @Test
    void unorderedPrefixResponsesSupportAllRangeAndFilterCases() throws Exception {
        for (Scenario op : Scenario.values()) {
            if (op.point() || op.write() || op.mixed() || op.batch()) {
                continue;
            }
            Query query = Query.of(op, 42, 200);
            List<Long> uids = new ArrayList<>();
            Lookuper lookup = key -> {
                long uid = key.getLong(0);
                uids.add(uid);
                List<InternalRow> batch = new ArrayList<>();
                for (int i = op.width() - 1; i >= 0; i--) {
                    batch.add(FlussBinding.encode(Event.generate(new Key(uid, i), op.width(), 7)));
                }
                return CompletableFuture.completedFuture(new LookupResult(batch));
            };
            var result = FlussBinding.readPrefixes(query, lookup);
            query.verify(result.rows());
            int prefixes = op.crossUser() ? 11 : 1;
            assertEquals(prefixes * op.width(), result.received());
            assertEquals(prefixes, uids.size());
            for (int i = 0; i < prefixes; i++) {
                assertEquals(42L + i, uids.get(i));
            }
        }
    }
}
