package benchmark.hbase;

import benchmark.core.Event;
import benchmark.core.Key;
import benchmark.core.EventDB;
import benchmark.core.Query;
import benchmark.core.Scenario;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.CompareOperator;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.AsyncBufferedMutator;
import org.apache.hadoop.hbase.client.AsyncConnection;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptorBuilder;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.ConnectionFactory;
import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.client.TableDescriptorBuilder;
import org.apache.hadoop.hbase.filter.FilterList;
import org.apache.hadoop.hbase.filter.SingleColumnValueFilter;
import org.apache.hadoop.hbase.util.Bytes;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;

public final class HBaseBinding extends EventDB {
    private static final byte[] FAMILY = Bytes.toBytes("f");
    private static final byte[] STATUS = Bytes.toBytes("status");
    private static final byte[] SCORE = Bytes.toBytes("score");
    private static final byte[] REV = Bytes.toBytes("rev");
    private static final byte[] PAYLOAD = Bytes.toBytes("payload");

    @FunctionalInterface
    interface Connector {
        Connection connect(Configuration config) throws IOException;

        default AsyncConnection connectAsync(Configuration config) throws Exception {
            return ConnectionFactory.createAsyncConnection(config).get();
        }
    }

    // A YCSB process runs one scenario. Only async mixed loads need both clients.
    private record Clients(Connection sync, AsyncConnection async) {}
    private static Clients shared;
    private static int references;
    private final Connector connector;
    private Clients clients;
    private TableName tableName;
    private Table table;
    private AsyncBufferedMutator mutator;

    public HBaseBinding() {
        this(ConnectionFactory::createConnection);
    }

    HBaseBinding(Connector connector) {
        this.connector = connector;
    }

    private static synchronized Clients acquire(Properties props, Connector connector, boolean async) throws Exception {
        if (props.getProperty("hbase.zookeeper.quorum", "").isBlank()) {
            throw new IllegalArgumentException("Missing hbase.zookeeper.quorum");
        }
        if (shared == null) {
            var config = HBaseConfiguration.create();
            props.stringPropertyNames().stream()
                    .filter(k -> k.startsWith("hbase.") || k.startsWith("zookeeper."))
                    .forEach(k -> config.set(k, props.getProperty(k)));
            boolean mixed = Scenario.valueOf(props.getProperty("scenario")).mixed();
            Connection sync = !async || mixed ? connector.connect(config) : null;
            try {
                shared = new Clients(sync, async ? connector.connectAsync(config) : null);
            } catch (Exception e) {
                try (sync) {
                    throw e;
                }
            }
        }
        references++;
        return shared;
    }

    private static synchronized void release() throws IOException {
        if (--references == 0) {
            try (var sync = shared.sync(); var async = shared.async()) {
                shared = null;
            }
        }
    }

    @Override
    protected void open(Properties props, String name) throws Exception {
        tableName = TableName.valueOf(name);
        clients = acquire(props, connector, asyncWrites());
        try {
            createOnLoad();
            if (clients.sync() != null) {
                table = clients.sync().getTable(tableName);
            }
            if (clients.async() != null) {
                mutator = clients.async().getBufferedMutator(tableName);
            }
        } catch (Exception e) {
            try {
                close();
            } catch (IOException cleanup) {
                e.addSuppressed(cleanup);
            }
            throw e;
        }
    }

    @Override
    protected void createTable(int users) throws Exception {
        var family = ColumnFamilyDescriptorBuilder.newBuilder(FAMILY).build();
        var descriptor = TableDescriptorBuilder.newBuilder(tableName).setColumnFamily(family).build();
        if (clients.async() != null) {
            clients.async().getAdmin().createTable(descriptor, splits(users)).get();
            return;
        }
        try (var admin = clients.sync().getAdmin()) {
            admin.createTable(descriptor, splits(users));
        }
    }

    @Override
    protected void close() throws IOException {
        if (clients == null) {
            return;
        }
        try (var t = table; var writer = mutator) {
            mutator = null;
            table = null;
        } finally {
            clients = null;
            release();
        }
    }

    static byte[][] splits(int users) {
        int regions = Math.min(users, SHARDS);
        byte[][] keys = new byte[regions - 1][];
        for (int i = 1; i < regions; i++) {
            keys[i - 1] = new Key((long) i * users / regions, 0).bytes();
        }
        return keys;
    }

    static Put encode(Event event) {
        return new Put(event.key().bytes())
                .addColumn(FAMILY, STATUS, Bytes.toBytes(event.status()))
                .addColumn(FAMILY, SCORE, Bytes.toBytes(event.score()))
                .addColumn(FAMILY, REV, Bytes.toBytes(event.rev()))
                .addColumn(FAMILY, PAYLOAD, event.payload());
    }

    static Event decode(org.apache.hadoop.hbase.client.Result row) {
        return new Event(Key.decode(row.getRow()), Bytes.toInt(row.getValue(FAMILY, STATUS)),
                Bytes.toInt(row.getValue(FAMILY, SCORE)), Bytes.toLong(row.getValue(FAMILY, REV)),
                row.getValue(FAMILY, PAYLOAD));
    }

    @Override
    protected CompletableFuture<Void> put(Event event) throws IOException {
        Put put = encode(event);
        if (asyncWrites()) {
            return mutator.mutate(put);
        }
        table.put(put);
        return CompletableFuture.completedFuture(null);
    }

    @Override
    protected void flushWrites() {
        if (mutator != null) {
            mutator.flush();
        }
    }

    @Override
    protected Event get(Key key) throws Exception {
        var row = table.get(new Get(key.bytes()).addFamily(FAMILY));
        return row.isEmpty() ? null : decode(row);
    }

    @Override
    protected List<Event> getBatch(List<Key> keys) throws IOException {
        List<Get> gets = new ArrayList<>(keys.size());
        for (Key key : keys) {
            gets.add(new Get(key.bytes()).addFamily(FAMILY));
        }
        var results = table.get(gets);
        List<Event> rows = new ArrayList<>(results.length);
        for (var row : results) {
            rows.add(row == null || row.isEmpty() ? null : decode(row));
        }
        return rows;
    }

    @Override
    protected ScanResult scan(Query query) throws Exception {
        List<Event> rows = new ArrayList<>();
        try (var scanner = table.getScanner(buildScan(query))) {
            for (var row = scanner.next(); row != null; row = scanner.next()) {
                rows.add(decode(row));
            }
        }
        return new ScanResult(rows, rows.size());
    }

    static Scan buildScan(Query query) {
        Scenario op = query.op();
        Scan scan = new Scan().addFamily(FAMILY);
        if (op.prefix()) {
            // The enhanced HBase client lacks setStartStopRowForPrefixScan. Row keys start
            // with a fixed-width big-endian uid, so the next uid is the exclusive bound.
            long uid = query.start().uid();
            scan.withStartRow(Bytes.toBytes(uid), true).withStopRow(Bytes.toBytes(uid + 1), false);
        } else if (op.reverse()) {
            scan.setReversed(true).withStartRow(query.end().bytes(), false)
                    .withStopRow(query.start().bytes(), true);
        } else {
            scan.withStartRow(query.start().bytes(), true).withStopRow(query.end().bytes(), false);
        }
        if (op.threshold() >= 0) {
            var status = new SingleColumnValueFilter(FAMILY, STATUS, CompareOperator.EQUAL, Bytes.toBytes(1));
            var score = new SingleColumnValueFilter(FAMILY, SCORE, CompareOperator.GREATER_OR_EQUAL,
                    Bytes.toBytes(op.threshold()));
            status.setFilterIfMissing(true);
            score.setFilterIfMissing(true);
            scan.setFilter(new FilterList(FilterList.Operator.MUST_PASS_ALL, status, score));
        }
        if (op.limit() < Integer.MAX_VALUE) {
            scan.setLimit(op.limit());
        }
        return scan;
    }
}
