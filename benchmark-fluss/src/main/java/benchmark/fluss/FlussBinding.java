package benchmark.fluss;

import benchmark.core.Event;
import benchmark.core.Key;
import benchmark.core.EventDB;
import benchmark.core.Query;
import benchmark.core.Scenario;

import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.client.lookup.LookupResult;
import org.apache.fluss.client.lookup.Lookuper;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.writer.UpsertWriter;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.metadata.ChangelogImage;
import org.apache.fluss.metadata.DatabaseDescriptor;
import org.apache.fluss.metadata.KvFormat;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.types.DataTypes;

import java.util.AbstractList;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;

public final class FlussBinding extends EventDB {
    // YCSB creates one binding per worker. Only the Connection is shared across workers.
    private static final SharedConnection SHARED = new SharedConnection(ConnectionFactory::createConnection);
    private final SharedConnection shared;
    private SharedConnection connections;
    private Connection connection;
    private TablePath path;
    private Table table;
    private Connection readerConnection;
    private Table readerTable;
    private Lookuper point;
    private Lookuper prefix;
    private UpsertWriter writer;

    public FlussBinding() {
        this(SHARED);
    }

    FlussBinding(SharedConnection connections) {
        this.shared = connections;
    }

    FlussBinding(UpsertWriter writer) {
        this();
        this.writer = writer;
    }

    FlussBinding(UpsertWriter writer, Lookuper point) {
        this(writer);
        this.point = point;
    }

    FlussBinding(Lookuper prefix) {
        this();
        this.prefix = prefix;
    }

    static final class SharedConnection {
        private final Function<Configuration, Connection> connect;
        private Connection shared;
        private Map<String, String> settings;
        private int references;
        private int peak;

        SharedConnection(Function<Configuration, Connection> connect) {
            this.connect = connect;
        }

        synchronized Connection acquire(Configuration config) {
            var requested = config.toMap();
            if (shared == null) {
                shared = connect.apply(config);
                settings = requested;
                peak = 0;
                System.err.println("[FLUSS-CONNECTION] opened");
            } else if (!settings.equals(requested)) {
                throw new IllegalStateException("Workers cannot share different Fluss client configurations");
            }
            references++;
            peak = Math.max(peak, references);
            return shared;
        }

        synchronized void release() throws Exception {
            if (--references == 0) {
                var last = shared;
                shared = null;
                settings = null;
                last.close();
                System.err.printf("[FLUSS-CONNECTION] closed peakWorkers=%d%n", peak);
            }
        }
    }

    @Override
    protected String defaultWriteMode() {
        return "async";
    }

    static Configuration clientConfig(Properties props) {
        if (props.getProperty("bootstrap.servers", "").isBlank()) {
            throw new IllegalArgumentException("Missing bootstrap.servers");
        }
        Configuration config = new Configuration();
        // A G01 worker waits for its only outstanding lookup before submitting the next key.
        if (Scenario.G01.name().equals(props.getProperty("scenario"))
                && Boolean.parseBoolean(props.getProperty("dotransactions", "true"))) {
            config.set(ConfigOptions.CLIENT_LOOKUP_MAX_BATCH_SIZE, 1);
        }
        props.stringPropertyNames().stream()
                .filter(k -> k.equals("bootstrap.servers") || k.startsWith("client."))
                .forEach(k -> config.setString(k, props.getProperty(k)));
        if (config.get(ConfigOptions.CLIENT_LOOKUP_MAX_BATCH_SIZE) < 1) {
            throw new IllegalArgumentException("client.lookup.max-batch-size must be positive");
        }
        // Fluss 1.0 checks the deadline before polling the lookup queue, even for a single key.
        var timeout = config.get(ConfigOptions.CLIENT_LOOKUP_BATCH_TIMEOUT);
        if (timeout.isZero() || timeout.isNegative()) {
            throw new IllegalArgumentException("client.lookup.batch-timeout must be positive");
        }
        return config;
    }

    @Override
    protected void open(Properties props, String name) throws Exception {
        if (writer != null || point != null || prefix != null) {
            return; // Injected clients for offline tests.
        }
        path = TablePath.of(props.getProperty("database", "benchmark"), name);
        var config = clientConfig(props);
        var mode = props.getProperty("fluss.connection.mode", "shared");
        connections = switch (mode) {
            case "shared" -> shared;
            case "independent", "shared-read" -> new SharedConnection(shared.connect);
            default -> throw new IllegalArgumentException("Unknown fluss.connection.mode: " + mode);
        };
        if (mode.equals("shared-read") && !List.of("M01", "M02").contains(props.getProperty("scenario"))) {
            throw new IllegalArgumentException("shared-read requires M01 or M02");
        }
        connection = connections.acquire(config);
        try {
            createOnLoad();
            table = connection.getTable(path);
            if (mode.equals("shared-read")) {
                readerConnection = shared.acquire(clientConfig(props));
                readerTable = readerConnection.getTable(path);
            }
        } catch (Exception e) {
            try {
                close();
            } catch (Exception cleanup) {
                e.addSuppressed(cleanup);
            }
            throw e;
        }
    }

    @Override
    protected void createTable(int users) throws Exception {
        try (var admin = connection.getAdmin()) {
            admin.createDatabase(path.getDatabaseName(), DatabaseDescriptor.EMPTY, true).get();
            admin.createTable(path, descriptor(getProperties()), false).get();
        }
    }

    @Override
    protected void close() throws Exception {
        if (connection == null) {
            return;
        }
        // EventDB drains the worker's callbacks before it closes the table.
        try (AutoCloseable release = connections::release;
             AutoCloseable closeTable = table;
             AutoCloseable releaseReads = readerConnection == null ? null : shared::release;
             AutoCloseable closeReads = readerTable) {
            // Resources close in reverse order, including on partial initialization.
        } finally {
            connection = null;
            readerConnection = null;
            readerTable = null;
            table = null;
            point = null;
            prefix = null;
            writer = null;
        }
    }

    static TableDescriptor descriptor(Properties props) {
        Schema schema = Schema.newBuilder()
                .column("uid", DataTypes.BIGINT().copy(false))
                .column("seq", DataTypes.INT().copy(false))
                .column("status", DataTypes.INT().copy(false))
                .column("score", DataTypes.INT().copy(false))
                .column("rev", DataTypes.BIGINT().copy(false))
                .column("payload", DataTypes.BYTES().copy(false))
                .primaryKey("uid", "seq")
                .build();
        var builder = TableDescriptor.builder().schema(schema).distributedBy(SHARDS, "uid");
        // Leave unspecified options absent so that the cluster supplies the defaults.
        String image = props.getProperty(ConfigOptions.TABLE_CHANGELOG_IMAGE.key());
        String log = props.getProperty(ConfigOptions.TABLE_LOG_FORMAT.key());
        String kv = props.getProperty(ConfigOptions.TABLE_KV_FORMAT.key());
        if (image != null) {
            builder.property(ConfigOptions.TABLE_CHANGELOG_IMAGE, ChangelogImage.valueOf(image));
        }
        if (log != null) {
            builder.logFormat(LogFormat.valueOf(log));
        }
        if (kv != null) {
            builder.kvFormat(KvFormat.valueOf(kv));
        }
        return builder.build();
    }

    static GenericRow encode(Event event) {
        return GenericRow.of(event.key().uid(), event.key().seq(), event.status(),
                event.score(), event.rev(), event.payload());
    }

    static Event decode(InternalRow row) {
        return new Event(new Key(row.getLong(0), row.getInt(1)), row.getInt(2),
                row.getInt(3), row.getLong(4), row.getBytes(5));
    }

    @Override
    protected CompletableFuture<?> put(Event event) throws Exception {
        if (writer == null) {
            writer = table.newUpsert().createWriter();
        }
        return writer.upsert(encode(event));
    }

    @Override
    protected void flushWrites() throws Exception {
        if (writer != null) {
            writer.flush();
        }
    }

    private Lookuper pointLookup() {
        if (point == null) {
            point = (readerTable == null ? table : readerTable).newLookup().createLookuper();
        }
        return point;
    }

    @Override
    protected Function<Key, CompletableFuture<Event>> asyncLookup() {
        return key -> pointLookup().lookup(GenericRow.of(key.uid(), key.seq()))
                .thenApply(FlussBinding::decodePoint);
    }

    private static Event decodePoint(LookupResult result) {
        var row = result.getSingletonRow();
        return row == null ? null : decode(row);
    }

    @Override
    protected Event get(Key key) throws Exception {
        return decodePoint(pointLookup().lookup(GenericRow.of(key.uid(), key.seq())).get());
    }

    private Lookuper prefixLookup() {
        if (prefix == null) {
            prefix = table.newLookup().lookupBy("uid").createLookuper();
        }
        return prefix;
    }

    @Override
    protected Function<Key, CompletableFuture<List<Event>>> asyncPrefixLookup() {
        return key -> prefixLookup().lookup(GenericRow.of(key.uid())).thenApply(FlussBinding::prefixRows);
    }

    // Decode each row on consumption, without retaining a second copy of the full prefix.
    private static List<Event> prefixRows(LookupResult result) {
        var rows = result.getRowList();
        return new AbstractList<>() {
            @Override
            public Event get(int index) {
                return decode(rows.get(index));
            }

            @Override
            public int size() {
                return rows.size();
            }
        };
    }

    @Override
    protected ScanResult scan(Query query) throws Exception {
        return readPrefixes(query, prefixLookup());
    }

    static ScanResult readPrefixes(Query query, Lookuper lookuper) throws Exception {
        Scenario op = query.op();
        if (op.prefix()) {
            // Synchronous prefix scenarios (P02 and P03). P01 uses asyncPrefixLookup.
            var rows = prefixRows(lookuper.lookup(GenericRow.of(query.start().uid())).get());
            return new ScanResult(rows, rows.size());
        }
        List<Event> rows = new ArrayList<>();
        Key end = query.end();
        int received = 0;
        for (long uid = query.start().uid(); uid <= end.uid(); uid++) {
            var batch = lookuper.lookup(GenericRow.of(uid)).get().getRowList();
            received += batch.size();
            for (InternalRow row : batch) {
                Event event = decode(row);
                if (event.key().compareTo(query.start()) < 0 || event.key().compareTo(end) >= 0) {
                    continue;
                }
                if (op.threshold() < 0 || (event.status() == 1 && event.score() >= op.threshold())) {
                    rows.add(event);
                }
            }
        }
        Comparator<Event> order = Comparator.comparing(Event::key);
        rows.sort(op.reverse() ? order.reversed() : order);
        if (rows.size() > op.limit()) {
            rows.subList(op.limit(), rows.size()).clear();
        }
        return new ScanResult(rows, received);
    }
}
