package benchmark.hbase;

import benchmark.core.Event;
import benchmark.core.Key;
import benchmark.core.Query;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellComparator;
import org.apache.hadoop.hbase.client.AsyncAdmin;
import org.apache.hadoop.hbase.client.AsyncBufferedMutator;
import org.apache.hadoop.hbase.client.AsyncConnection;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.Durability;
import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.filter.FilterList;
import org.apache.hadoop.hbase.filter.SingleColumnValueFilter;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import site.ycsb.DBException;
import site.ycsb.Status;
import site.ycsb.measurements.Measurements;

import java.io.IOException;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;

import static benchmark.core.Scenario.*;
import static org.junit.jupiter.api.Assertions.*;

class HBaseBindingTest {
    @BeforeAll
    static void measurements() {
        Measurements.setProperties(new Properties());
    }

    private static <T> T stub(Class<T> type, InvocationHandler handler) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type}, handler));
    }

    private static HBaseBinding worker(HBaseBinding.Connector connector) {
        var db = new HBaseBinding(connector);
        var props = new Properties();
        props.setProperty("hbase.zookeeper.quorum", "test");
        props.setProperty("scenario", "B01");
        props.setProperty("table", "events_c1000");
        db.setProperties(props);
        return db;
    }

    private static class WriteClients implements HBaseBinding.Connector {
        final List<CompletableFuture<Void>> pending = new ArrayList<>();
        final CountDownLatch flushed = new CountDownLatch(1);
        final AtomicInteger closed = new AtomicInteger();
        int syncWrites;
        int syncConnections;
        int tableCreations;
        int asyncConnections;
        int mutators;

        @Override
        public Connection connect(Configuration config) {
            syncConnections++;
            return stub(Connection.class, (connection, method, args) -> switch (method.getName()) {
                case "getConfiguration" -> config;
                case "close" -> null;
                case "getTable" -> stub(Table.class, (table, call, params) -> {
                    if ("put".equals(call.getName())) {
                        assertInstanceOf(Put.class, params[0]);
                        syncWrites++;
                    } else if ("get".equals(call.getName())) {
                        return Result.EMPTY_RESULT;
                    } else {
                        assertEquals("close", call.getName());
                    }
                    return null;
                });
                default -> throw new AssertionError(method);
            });
        }

        @Override
        public AsyncConnection connectAsync(Configuration config) {
            assertEquals("test", config.get("hbase.zookeeper.quorum"));
            asyncConnections++;
            return stub(AsyncConnection.class, (connection, method, args) -> {
                if ("close".equals(method.getName())) {
                    closed.incrementAndGet();
                    return null;
                }
                if ("getAdmin".equals(method.getName())) {
                    return stub(AsyncAdmin.class, (admin, call, params) -> {
                        assertEquals("createTable", call.getName());
                        assertEquals(89, ((byte[][]) params[1]).length);
                        tableCreations++;
                        return CompletableFuture.completedFuture(null);
                    });
                }
                assertEquals("getBufferedMutator", method.getName());
                mutators++;
                return stub(AsyncBufferedMutator.class, (writer, call, params) -> {
                    switch (call.getName()) {
                        case "mutate" -> {
                            assertInstanceOf(Put.class, params[0]);
                            var ack = new CompletableFuture<Void>();
                            pending.add(ack);
                            return ack;
                        }
                        case "flush" -> flushed.countDown();
                        case "close" -> closed.incrementAndGet();
                        default -> throw new AssertionError(call);
                    }
                    return null;
                });
            });
        }

        HBaseBinding open(String mode) {
            var db = worker(this);
            db.getProperties().setProperty("scenario", "U01");
            if (mode != null) {
                db.getProperties().setProperty("write.mode", mode);
            }
            db.init();
            return db;
        }
    }

    @Test
    void asyncLoadUsesAsyncAdminAndMutatorWithoutSyncConnection() throws Exception {
        var clients = new WriteClients();
        var db = worker(clients);
        var props = db.getProperties();
        props.setProperty("scenario", "I01");
        props.setProperty("recordcount", "100000");
        props.setProperty("dotransactions", "false");
        props.setProperty("write.mode", "async");
        db.init();
        try {
            assertEquals(1, clients.tableCreations);
            assertEquals(0, clients.syncConnections);
            var key = new Key(0, 0);
            assertEquals(Status.OK, db.insert("events", key.external(), Event.generate(key, 1000, 0).fields()));
            clients.pending.get(0).complete(null);
        } finally {
            db.cleanup();
        }
        assertEquals(2, clients.closed.get());
    }

    @Test
    void mixedAsyncUsesTableForReadsAndMutatorForWrites() throws Exception {
        var clients = new WriteClients();
        var db = worker(clients);
        db.getProperties().setProperty("scenario", "M01");
        db.getProperties().setProperty("write.mode", "async");
        db.init();
        try {
            assertEquals(1, clients.syncConnections);
            assertEquals(1, clients.asyncConnections);
            assertNull(db.get(new Key(42, 1)));
            assertEquals(Status.OK, update(db, 2));
            clients.pending.get(0).complete(null);
        } finally {
            db.cleanup();
        }
    }

    private static Status update(HBaseBinding db, int seq) {
        var key = new Key(5, seq);
        return db.update("events_c1000", key.external(), Event.generate(key, 1000, 1).fields());
    }

    @Test
    void defaultUpdatesUseTablePutWithoutAsyncConnections() throws Exception {
        var clients = new WriteClients();
        var db = clients.open(null);
        try {
            assertEquals("sync", db.getProperties().getProperty("write.mode"));
            assertEquals(Status.OK, update(db, 0));
            assertEquals(1, clients.syncWrites);
            assertEquals(0, clients.asyncConnections);
        } finally {
            db.cleanup();
        }
    }

    @Test
    @Timeout(5)
    void asyncWorkersShareConnectionAndWaitForLastAckAfterFlush() throws Exception {
        var clients = new WriteClients();
        var first = clients.open("async");
        var second = clients.open("async");
        assertEquals(1, clients.asyncConnections);
        assertEquals(2, clients.mutators);
        assertEquals(Status.OK, update(first, 1));
        assertEquals(Status.OK, update(first, 2));
        assertEquals(0, clients.syncWrites);
        clients.pending.get(1).complete(null);
        var cleanup = CompletableFuture.runAsync(() -> assertDoesNotThrow(first::cleanup));
        clients.flushed.await();
        assertFalse(cleanup.isDone());
        assertEquals(0, clients.closed.get());
        clients.pending.get(0).complete(null);
        cleanup.get();
        assertEquals(1, clients.closed.get());
        second.cleanup();
        assertEquals(3, clients.closed.get());
    }

    @Test
    @Timeout(5)
    void lateHBaseFailureRejectsRunAndClosesMutator() throws Exception {
        var clients = new WriteClients();
        var db = clients.open("async");
        assertEquals(Status.OK, update(db, 0));
        var cleanup = CompletableFuture.supplyAsync(() -> assertThrows(DBException.class, db::cleanup));
        clients.flushed.await();
        var error = new IOException("region unavailable");
        clients.pending.get(0).completeExceptionally(error);
        assertSame(error, cleanup.get().getCause().getCause());
        assertEquals(2, clients.closed.get());
    }

    @Test
    void concurrentWorkersShareConnectionButCloseTheirOwnTables() throws Exception {
        var opens = new AtomicInteger();
        var closes = new AtomicInteger();
        var tables = new AtomicInteger();
        var tableCloses = new AtomicInteger();
        HBaseBinding.Connector factory = config -> {
            opens.incrementAndGet();
            return stub(Connection.class, (connection, method, args) -> switch (method.getName()) {
                case "getTable" -> {
                    tables.incrementAndGet();
                    yield stub(Table.class, (table, call, params) -> {
                        assertEquals("close", call.getName());
                        tableCloses.incrementAndGet();
                        return null;
                    });
                }
                case "close" -> {
                    closes.incrementAndGet();
                    yield null;
                }
                default -> throw new AssertionError(method);
            });
        };
        var workers = List.of(worker(factory), worker(factory), worker(factory));
        workers.parallelStream().forEach(HBaseBinding::init);
        assertEquals(1, opens.get());
        assertEquals(3, tables.get());
        workers.get(0).cleanup();
        workers.get(1).cleanup();
        assertEquals(2, tableCloses.get());
        assertEquals(0, closes.get());
        workers.get(2).cleanup();
        assertEquals(3, tableCloses.get());
        assertEquals(1, closes.get());
        var next = worker(factory);
        next.init();
        next.cleanup();
        assertEquals(2, opens.get());
        assertEquals(2, closes.get());
    }

    @Test
    void failedInitializationReleasesItsReferenceExactlyOnce() throws Exception {
        var closes = new AtomicInteger();
        var db = worker(config -> stub(Connection.class, (connection, method, args) -> {
            if ("getTable".equals(method.getName())) {
                throw new IOException("table unavailable");
            }
            assertEquals("close", method.getName());
            closes.incrementAndGet();
            return null;
        }));
        db.init();
        assertEquals(1, closes.get());
        db.cleanup();
        assertEquals(1, closes.get());
    }

    @Test
    void multiGetUsesOneTableCallAndPreservesMissingSlots() throws Exception {
        var keys = List.of(new Key(5, 99), new Key(1, 2));
        var calls = new AtomicInteger();
        var db = worker(config -> stub(Connection.class, (connection, method, args) -> {
            if ("close".equals(method.getName())) {
                return null;
            }
            assertEquals("getTable", method.getName());
            return stub(Table.class, (table, call, params) -> {
                if ("close".equals(call.getName())) {
                    return null;
                }
                assertEquals("get", call.getName());
                calls.incrementAndGet();
                List<?> gets = (List<?>) params[0];
                assertEquals(keys.size(), gets.size());
                for (int i = 0; i < keys.size(); i++) {
                    var get = (Get) gets.get(i);
                    assertEquals(keys.get(i), Key.decode(get.getRow()));
                    assertTrue(get.getFamilyMap().containsKey(Bytes.toBytes("f")));
                }
                var put = HBaseBinding.encode(Event.generate(keys.get(0), 1000, 7));
                var cells = new ArrayList<Cell>(put.getFamilyCellMap().firstEntry().getValue());
                cells.sort(CellComparator.getInstance());
                return new Result[]{Result.create(cells), Result.EMPTY_RESULT};
            });
        }));
        db.init();
        try {
            var rows = db.getBatch(keys);
            assertEquals(1, calls.get());
            assertEquals(keys.get(0), rows.get(0).key());
            rows.get(0).verify(1000);
            assertNull(rows.get(1));
        } finally {
            db.cleanup();
        }
    }

    @Test
    void fullPutRoundTripUsesDefaultDurability() {
        Event row = Event.generate(new Key(42, 200), 1000, 19);
        var put = HBaseBinding.encode(row);
        assertEquals(Durability.USE_DEFAULT, put.getDurability());
        var cells = new ArrayList<Cell>(put.getFamilyCellMap().firstEntry().getValue());
        cells.sort(CellComparator.getInstance());
        var decoded = HBaseBinding.decode(Result.create(cells));
        assertEquals(row.key(), decoded.key());
        assertEquals(row.rev(), decoded.rev());
        decoded.verify(1000);
    }

    @Test
    void rangeAndPrefixScansInheritClientSettings() {
        var defaults = new Scan();
        for (var op : List.of(S01, P01)) {
            var scan = HBaseBinding.buildScan(Query.of(op, 42, 0));
            assertEquals(defaults.getCaching(), scan.getCaching());
            assertEquals(defaults.getCacheBlocks(), scan.getCacheBlocks());
        }
    }

    @Test
    void reverseScanFlipsBoundsAndInclusivity() {
        for (var op : new benchmark.core.Scenario[]{S01, S04}) {
            var forward = HBaseBinding.buildScan(Query.of(op, 42, 200));
            var reverse = HBaseBinding.buildScan(Query.of(op == S01 ? R01 : R03, 42, 200));
            assertEquals(op == S01 ? new Key(42, 200) : new Key(42, 500), Key.decode(forward.getStartRow()));
            assertEquals(op == S01 ? new Key(42, 300) : new Key(52, 500), Key.decode(forward.getStopRow()));
            assertTrue(forward.includeStartRow());
            assertFalse(forward.includeStopRow());
            assertTrue(reverse.isReversed());
            assertArrayEquals(forward.getStartRow(), reverse.getStopRow());
            assertArrayEquals(forward.getStopRow(), reverse.getStartRow());
            assertFalse(reverse.includeStartRow());
            assertTrue(reverse.includeStopRow());
        }
        assertEquals(10, HBaseBinding.buildScan(Query.of(R02, 42, 0)).getLimit());
    }

    @Test
    void filtersAndLimitApplyToTheWholeScan() {
        var scan = HBaseBinding.buildScan(Query.of(L01, 42, 0));
        assertEquals(10, scan.getLimit());
        var filters = (FilterList) scan.getFilter();
        assertEquals(FilterList.Operator.MUST_PASS_ALL, filters.getOperator());
        assertEquals(2, filters.size());
        for (var filter : filters.getFilters()) {
            assertTrue(((SingleColumnValueFilter) filter).getFilterIfMissing());
        }
    }

    @Test
    void regionSplitsAndPrefixBoundariesUseBigEndianKeys() {
        var splits = HBaseBinding.splits(1000);
        assertEquals(89, splits.length);
        for (int i = 1; i <= splits.length; i++) {
            assertEquals(new Key(i * 1000 / 90, 0), Key.decode(splits[i - 1]));
        }
        for (long uid : new long[] {0, 42, 255, 65535, 99999}) {
            var scan = HBaseBinding.buildScan(Query.of(P01, uid, 0));
            assertArrayEquals(Bytes.toBytes(uid), scan.getStartRow());
            assertArrayEquals(Bytes.toBytes(uid + 1), scan.getStopRow());
            assertTrue(scan.includeStartRow());
            assertFalse(scan.includeStopRow());
        }
    }
}
