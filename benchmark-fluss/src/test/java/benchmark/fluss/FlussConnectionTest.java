package benchmark.fluss;

import benchmark.core.Event;
import benchmark.core.Key;

import org.apache.fluss.client.Connection;
import org.apache.fluss.client.lookup.Lookup;
import org.apache.fluss.client.lookup.LookupResult;
import org.apache.fluss.client.lookup.Lookuper;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.writer.Upsert;
import org.apache.fluss.client.table.writer.UpsertResult;
import org.apache.fluss.client.table.writer.UpsertWriter;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import site.ycsb.DBException;
import site.ycsb.Status;
import site.ycsb.measurements.Measurements;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class FlussConnectionTest {
    @BeforeAll
    static void measurements() {
        Measurements.setProperties(new Properties());
    }

    private static <T> T stub(Class<T> type, InvocationHandler handler) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type}, handler));
    }

    private static FlussBinding worker(FlussBinding.SharedConnection shared, Properties props) {
        var binding = new FlussBinding(shared);
        binding.setProperties(props);
        binding.init();
        return binding;
    }

    private static Properties settings() {
        var props = new Properties();
        props.setProperty("scenario", "M01");
        props.setProperty("table", "events_c1000");
        props.setProperty("bootstrap.servers", "example:9123");
        return props;
    }

    @Test
    @Timeout(20)
    void workersShareOneConnectionAndDrainTheirOwnClientsBeforeClosing() throws Exception {
        exerciseWorkers("shared", 1);
    }

    @Test
    @Timeout(20)
    void independentWorkersKeepPrivateConnections() throws Exception {
        exerciseWorkers("independent", 32);
    }

    @Test
    @Timeout(20)
    void sharedReadUsesOneReaderConnectionAndOneWriterConnectionPerWorker() throws Exception {
        exerciseWorkers("shared-read", 33);
    }

    private static void exerciseWorkers(String mode, int expectedConnections) throws Exception {
        int count = 32;
        var opened = new AtomicInteger();
        var closed = new AtomicInteger();
        var tables = new AtomicInteger();
        var tableCloses = new AtomicInteger();
        var readers = new AtomicInteger();
        var writers = new AtomicInteger();
        var flushed = new AtomicInteger();
        var key = new Key(12, 7);
        var event = Event.generate(key, 1000, 0);
        var lookupResults = ThreadLocal.withInitial(CompletableFuture<LookupResult>::new);
        var readerConnections = java.util.concurrent.ConcurrentHashMap.<Integer>newKeySet();
        var writerConnections = java.util.concurrent.ConcurrentHashMap.<Integer>newKeySet();
        var shared = new FlussBinding.SharedConnection(config -> {
            int id = opened.incrementAndGet();
            var liveTables = new AtomicInteger();
            return stub(Connection.class, (conn, op, params) -> switch (op.getName()) {
                case "getTable" -> {
                    tables.incrementAndGet();
                    liveTables.incrementAndGet();
                    var owner = Thread.currentThread();
                    var lookup = lookupResults.get();
                    var ack = new CompletableFuture<UpsertResult>();
                    yield stub(Table.class, (table, method, args) -> {
                        assertSame(owner, Thread.currentThread());
                        return switch (method.getName()) {
                            case "newLookup" -> stub(Lookup.class, (l, create, arguments) -> {
                                assertEquals("createLookuper", create.getName());
                                readerConnections.add(id);
                                readers.incrementAndGet();
                                return (Lookuper) row -> lookup;
                            });
                            case "newUpsert" -> stub(Upsert.class, (u, create, arguments) -> {
                                assertEquals("createWriter", create.getName());
                                writerConnections.add(id);
                                writers.incrementAndGet();
                                return stub(UpsertWriter.class, (w, call, inputs) -> switch (call.getName()) {
                                    case "upsert" -> ack;
                                    case "flush" -> {
                                        flushed.incrementAndGet();
                                        ack.complete(UpsertResult.empty());
                                        lookup.complete(new LookupResult(FlussBinding.encode(event)));
                                        yield null;
                                    }
                                    default -> throw new AssertionError(call);
                                });
                            });
                            case "close" -> {
                                assertTrue(lookup.isDone());
                                if (writerConnections.contains(id)) {
                                    assertTrue(ack.isDone());
                                }
                                liveTables.decrementAndGet();
                                tableCloses.incrementAndGet();
                                yield null;
                            }
                            default -> throw new AssertionError(method);
                        };
                    });
                }
                case "close" -> {
                    assertEquals(0, liveTables.get());
                    closed.incrementAndGet();
                    yield null;
                }
                default -> throw new AssertionError(op);
            });
        });
        var ready = new CyclicBarrier(count);
        var pool = Executors.newFixedThreadPool(count);
        var props = settings();
        if (!mode.equals("shared")) {
            props.setProperty("fluss.connection.mode", mode);
        }
        try {
            var jobs = new ArrayList<java.util.concurrent.Future<Void>>();
            for (int i = 0; i < count; i++) {
                jobs.add(pool.submit(() -> {
                    var db = worker(shared, props);
                    try {
                        assertEquals(Status.OK, db.read("events", key.external(), null, new HashMap<>()));
                        assertEquals(Status.OK, db.update("events", key.external(), event.fields()));
                        ready.await(10, TimeUnit.SECONDS);
                    } finally {
                        db.cleanup();
                    }
                    return null;
                }));
            }
            for (var job : jobs) {
                job.get();
            }
        } finally {
            pool.shutdownNow();
        }
        assertEquals(expectedConnections, opened.get());
        assertEquals(expectedConnections, closed.get());
        assertEquals(mode.equals("shared-read") ? 2 * count : count, tables.get());
        assertEquals(mode.equals("independent") ? count : 1, readerConnections.size());
        assertEquals(mode.equals("shared") ? 1 : count, writerConnections.size());
        assertEquals(mode.equals("shared-read"), java.util.Collections.disjoint(readerConnections, writerConnections));
        assertEquals(count, readers.get());
        assertEquals(count, writers.get());
        assertEquals(count, flushed.get());
        assertEquals(tables.get(), tableCloses.get());
        assertEquals(Integer.toString(count), props.getProperty("benchmark.writes.confirmed"));
    }

    @Test
    void failedWorkerDoesNotCloseOtherWorkersConnectionOrLeakItsReference() throws Exception {
        var opens = new AtomicInteger();
        var closes = new AtomicInteger();
        var calls = new AtomicInteger();
        var shared = new FlussBinding.SharedConnection(config -> {
            opens.incrementAndGet();
            return stub(Connection.class, (conn, op, args) -> switch (op.getName()) {
                case "getTable" -> {
                    if (calls.incrementAndGet() == 2) {
                        throw new IllegalStateException("table unavailable");
                    }
                    yield stub(Table.class, (t, call, params) -> null);
                }
                case "close" -> {
                    closes.incrementAndGet();
                    yield null;
                }
                default -> throw new AssertionError(op);
            });
        });
        var first = worker(shared, settings());
        var failed = worker(shared, settings());
        assertEquals(Status.ERROR, failed.read("events", "1:2", null, new HashMap<>()));
        failed.cleanup();
        assertEquals(0, closes.get());
        first.cleanup();
        assertEquals(1, closes.get());
        worker(shared, settings()).cleanup();
        assertEquals(2, opens.get());
        assertEquals(2, closes.get());
    }

    @Test
    void incompatibleSettingsAndFailedTableCloseDoNotLeakConnection() throws Exception {
        var closes = new AtomicInteger();
        var shared = new FlussBinding.SharedConnection(config ->
                stub(Connection.class, (conn, op, args) -> switch (op.getName()) {
                    case "getTable" -> stub(Table.class, (t, call, params) -> {
                        throw new IllegalStateException("table close failed");
                    });
                    case "close" -> {
                        closes.incrementAndGet();
                        yield null;
                    }
                    default -> throw new AssertionError(op);
                }));
        var first = worker(shared, settings());
        var other = settings();
        other.setProperty("bootstrap.servers", "another:9123");
        var rejected = worker(shared, other);
        assertEquals(Status.ERROR, rejected.read("events", "1:2", null, new HashMap<>()));
        rejected.cleanup();
        assertEquals(0, closes.get());
        assertThrows(DBException.class, first::cleanup);
        assertEquals(1, closes.get());
    }
}
