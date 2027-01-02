package bench;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.config.DefaultDriverOption;
import com.datastax.oss.driver.api.core.config.DriverConfigLoader;
import com.datastax.oss.driver.api.core.cql.BatchStatementBuilder;
import com.datastax.oss.driver.api.core.cql.BatchType;
import com.datastax.oss.driver.api.core.cql.BoundStatement;
import com.datastax.oss.driver.api.core.cql.BoundStatementBuilder;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import com.datastax.oss.driver.api.core.cql.Statement;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import javax.management.MBeanServerConnection;
import javax.management.ObjectName;
import javax.management.remote.JMXConnector;
import javax.management.remote.JMXConnectorFactory;
import javax.management.remote.JMXServiceURL;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.TimeStampVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;

/**
 * Cassandra's tables, written with its Java driver: asynchronous prepared statements, IN_FLIGHT of them at a time.
 *
 * <p>Both layouts have three tables for one of the workload: the values ({@code name}), which partitions a series has
 * ({@code name_parts}), and its newest values ({@code name_latest}). A partition is written to {@code name_parts}
 * once: the writer remembers all that it wrote. The newest values are written with the time of the value as the time
 * of the write, so a late one doesn't replace a newer one.
 *
 * <p>Default: as an IoT platform keeps any device's data, a row for each value, split by device, measurement, and
 * month, and an INSERT for each. Tuned: a row for each reading, split by device and day, the newest first, in
 * time-window compaction by day; the rows of a partition go together in unlogged batches. The time of a write is the
 * newest time of the data that has come, so that the compaction's windows are those of a table that is written live.
 */
final class CassandraTables implements Tables {
    /** The driver sends up to 1,024 requests at a time on its connection, and refuses more. */
    private static final int IN_FLIGHT = 1000;

    /** Rows of a batch. The server warns of batches over 5 KiB. */
    private static final int BATCH_ROWS = 50;

    private final CqlSession session;
    private final boolean tuned;
    private final String keyspace;
    private final String jmx;
    private final Semaphore room = new Semaphore(IN_FLIGHT);
    private final AtomicReference<Throwable> failed = new AtomicReference<>();
    private final Map<String, Target> targets = new HashMap<>();

    /** A table of the workload: what to write for it, and the partitions that are known. */
    private static final class Target {
        final Spec spec;
        final List<Field> values;
        final Map<String, PreparedStatement> insert = new HashMap<>(); // default: by the type of the value
        final Map<String, PreparedStatement> latest = new HashMap<>();
        PreparedStatement part;
        final Set<String> parts = new HashSet<>();
        long newest = Long.MIN_VALUE;

        Target(Spec spec, List<Field> values) {
            this.spec = spec;
            this.values = values;
        }
    }

    CassandraTables(boolean tuned, Map<String, String> options) {
        this.tuned = tuned;
        this.keyspace = options.get("keyspace");
        this.jmx = options.get("jmx");
        String[] address = options.get("address").split(":");
        DriverConfigLoader config = DriverConfigLoader.programmaticBuilder()
                .withDuration(DefaultDriverOption.REQUEST_TIMEOUT, Duration.ofSeconds(60))
                .build();
        session = CqlSession.builder()
                .addContactPoint(new InetSocketAddress(address[0], Integer.parseInt(address[1])))
                .withLocalDatacenter("datacenter1")
                .withConfigLoader(config)
                .build();
        session.execute("CREATE KEYSPACE IF NOT EXISTS " + keyspace
                + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
    }

    @Override
    public void create(Spec spec, Schema schema) {
        String table = keyspace + "." + spec.name();
        List<Field> fields = schema.getFields();
        if (spec.timeColumn() == null) { // a table of devices: a row each
            Target target = new Target(spec, fields);
            session.execute("CREATE TABLE " + table + " (" + columns(fields) + ", PRIMARY KEY (\"" + fields.get(0).getName() + "\"))");
            target.insert.put("", insert(table, names(fields), ""));
            targets.put(spec.name(), target);
            return;
        }
        if (spec.seriesKey().size() != 1) {
            throw new IllegalArgumentException(spec.name() + ": the layouts are for series with a key of one column");
        }
        List<Field> values = fields.stream()
                .filter(f -> !f.getName().equals(spec.timeColumn()) && !spec.seriesKey().contains(f.getName()))
                .toList();
        Target target = new Target(spec, values);
        if (tuned) {
            session.execute("CREATE TABLE " + table + " (series text, part timestamp, time timestamp, " + columns(values)
                    + ", PRIMARY KEY ((series, part), time)) WITH CLUSTERING ORDER BY (time DESC) AND compaction ="
                    + " {'class': 'TimeWindowCompactionStrategy', 'compaction_window_unit': 'DAYS', 'compaction_window_size': 1}");
            session.execute("CREATE TABLE " + table + "_parts (series text, part timestamp, PRIMARY KEY (series, part))");
            session.execute("CREATE TABLE " + table + "_latest (series text PRIMARY KEY, time timestamp, " + columns(values) + ")");
            target.insert.put("", insert(table, "series, part, time, " + names(values), " USING TIMESTAMP ?"));
            target.latest.put("", insert(table + "_latest", "series, time, " + names(values), " USING TIMESTAMP ?"));
            target.part = insert(table + "_parts", "series, part", "");
        } else {
            String typed = "bool_v boolean, long_v bigint, dbl_v double, str_v text";
            session.execute("CREATE TABLE " + table + " (series text, key text, part timestamp, time timestamp, " + typed
                    + ", PRIMARY KEY ((series, key, part), time))");
            session.execute("CREATE TABLE " + table + "_parts (series text, key text, part timestamp, PRIMARY KEY ((series, key), part))");
            session.execute("CREATE TABLE " + table + "_latest (series text, key text, time timestamp, " + typed + ", PRIMARY KEY (series, key))");
            for (String column : values.stream().map(CassandraTables::valueColumn).collect(Collectors.toSet())) {
                target.insert.put(column, insert(table, "series, key, part, time, " + column, ""));
                target.latest.put(column, insert(table + "_latest", "series, key, time, " + column, " USING TIMESTAMP ?"));
            }
            target.part = insert(table + "_parts", "series, key, part", "");
        }
        targets.put(spec.name(), target);
    }

    private PreparedStatement insert(String table, String columns, String more) {
        String marks = Arrays.stream(columns.split(",")).map(c -> "?").collect(Collectors.joining(", "));
        return session.prepare("INSERT INTO " + table + " (" + columns + ") VALUES (" + marks + ")" + more);
    }

    private static String names(List<Field> fields) {
        return fields.stream().map(f -> "\"" + f.getName() + "\"").collect(Collectors.joining(", "));
    }

    private static String columns(List<Field> fields) {
        return fields.stream().map(f -> "\"" + f.getName() + "\" " + type(f)).collect(Collectors.joining(", "));
    }

    private static String type(Field field) {
        ArrowType type = field.getType();
        if (type instanceof ArrowType.Bool) return "boolean";
        if (type instanceof ArrowType.Int number) return number.getBitWidth() == 64 ? "bigint" : "int";
        if (type instanceof ArrowType.FloatingPoint) return "double";
        if (type instanceof ArrowType.Utf8) return "text";
        throw new IllegalArgumentException("no Cassandra type for " + field);
    }

    /** The column of the default layout that has the values of a measurement. */
    private static String valueColumn(Field field) {
        return switch (type(field)) {
            case "boolean" -> "bool_v";
            case "int", "bigint" -> "long_v";
            case "double" -> "dbl_v";
            default -> "str_v";
        };
    }

    /** A value as the protocol has it; whole numbers in 8 bytes if {@code wide}. */
    private static ByteBuffer bytes(Object value, boolean wide) {
        if (value instanceof Boolean b) return ByteBuffer.wrap(new byte[] {(byte) (b ? 1 : 0)});
        if (value instanceof Double d) return bytes(Double.doubleToRawLongBits(d));
        if (value instanceof Float f) return bytes(Double.doubleToRawLongBits(f));
        if (value instanceof Long l) return bytes((long) l);
        if (value instanceof Number n) return wide ? bytes(n.longValue()) : ByteBuffer.allocate(4).putInt(0, n.intValue());
        return bytes(value.toString());
    }

    private static ByteBuffer bytes(long value) {
        return ByteBuffer.allocate(8).putLong(0, value);
    }

    private static ByteBuffer bytes(String value) {
        return ByteBuffer.wrap(value.getBytes(StandardCharsets.UTF_8));
    }

    /** The start of the partition that a time (in milliseconds) is in. */
    private long part(long time) {
        if (tuned) {
            return Math.floorDiv(time, 86_400_000L) * 86_400_000L;
        }
        return Instant.ofEpochMilli(time).atOffset(ZoneOffset.UTC).toLocalDate().withDayOfMonth(1)
                .atStartOfDay().toInstant(ZoneOffset.UTC).toEpochMilli();
    }

    /** Sends a statement when there is room for it. */
    private void send(Statement<?> statement) throws Exception {
        room.acquire();
        session.executeAsync(statement).whenComplete((done, error) -> {
            if (error != null) {
                failed.compareAndSet(null, error);
            }
            room.release();
        });
    }

    /** Waits until the server has all that was sent. */
    private void settle() throws Exception {
        room.acquire(IN_FLIGHT);
        room.release(IN_FLIGHT);
        Throwable error = failed.getAndSet(null);
        if (error != null) {
            throw new IllegalStateException("a write failed", error);
        }
    }

    @Override
    public void append(String table, Batches batches) throws Exception {
        Target target = targets.get(table);
        while (batches.next()) {
            VectorSchemaRoot root = batches.root();
            if (target.spec.timeColumn() == null) {
                devices(target, root);
            } else if (tuned) {
                readings(target, root);
            } else {
                values(target, root);
            }
        }
        settle();
    }

    private void devices(Target target, VectorSchemaRoot root) throws Exception {
        for (int row = 0; row < root.getRowCount(); row++) {
            BoundStatementBuilder bound = target.insert.get("").boundStatementBuilder();
            set(bound, 0, root.getFieldVectors(), row, false);
            send(bound.build());
        }
    }

    /**
     * Sets a row's values from the place {@code at}. A null isn't sent, as it would be stored as a deletion, except
     * where it has to {@code replace} an older value.
     */
    private static void set(BoundStatementBuilder bound, int at, List<FieldVector> vectors, int row, boolean replace) {
        for (FieldVector vector : vectors) {
            if (!vector.isNull(row)) {
                bound.setBytesUnsafe(at, bytes(vector.getObject(row), false));
            } else if (replace) {
                bound.setToNull(at);
            }
            at++;
        }
    }

    /** The times of the rows in milliseconds. */
    private static long[] times(Target target, VectorSchemaRoot root) {
        TimeStampVector vector = (TimeStampVector) root.getVector(target.spec.timeColumn());
        long[] times = new long[root.getRowCount()];
        for (int row = 0; row < times.length; row++) {
            times[row] = Math.floorDiv(vector.get(row), 1000L);
        }
        return times;
    }

    private static String[] series(Target target, VectorSchemaRoot root) {
        FieldVector vector = root.getVector(target.spec.seriesKey().get(0));
        String[] series = new String[root.getRowCount()];
        for (int row = 0; row < series.length; row++) {
            series[row] = vector.getObject(row).toString();
        }
        return series;
    }

    /** The default layout: an INSERT for each value. */
    private void values(Target target, VectorSchemaRoot root) throws Exception {
        long[] times = times(target, root);
        String[] series = series(target, root);
        for (Field field : target.values) {
            FieldVector vector = root.getVector(field.getName());
            PreparedStatement insert = target.insert.get(valueColumn(field));
            ByteBuffer key = bytes(field.getName());
            Map<String, Integer> newest = new HashMap<>();
            for (int row = 0; row < times.length; row++) {
                if (vector.isNull(row)) {
                    continue;
                }
                long part = part(times[row]);
                if (target.parts.add(field.getName() + ' ' + part + ' ' + series[row])) {
                    send(target.part.boundStatementBuilder()
                            .setString(0, series[row]).setBytesUnsafe(1, key.duplicate()).setBytesUnsafe(2, bytes(part)).build());
                }
                send(insert.boundStatementBuilder()
                        .setString(0, series[row])
                        .setBytesUnsafe(1, key.duplicate())
                        .setBytesUnsafe(2, bytes(part))
                        .setBytesUnsafe(3, bytes(times[row]))
                        .setBytesUnsafe(4, bytes(vector.getObject(row), true))
                        .build());
                newest.merge(series[row], row, (a, b) -> times[a] >= times[b] ? a : b);
            }
            for (Map.Entry<String, Integer> entry : newest.entrySet()) {
                int row = entry.getValue();
                send(target.latest.get(valueColumn(field)).boundStatementBuilder()
                        .setString(0, entry.getKey())
                        .setBytesUnsafe(1, key.duplicate())
                        .setBytesUnsafe(2, bytes(times[row]))
                        .setBytesUnsafe(3, bytes(vector.getObject(row), true))
                        .setLong(4, times[row] * 1000)
                        .build());
            }
        }
    }

    /** The tuned layout: batches of the rows of a partition. */
    private void readings(Target target, VectorSchemaRoot root) throws Exception {
        long[] times = times(target, root);
        String[] series = series(target, root);
        List<FieldVector> vectors = target.values.stream().map(f -> root.getVector(f.getName())).toList();
        Integer[] order = new Integer[times.length];
        Arrays.setAll(order, i -> i);
        Arrays.sort(order, Comparator.<Integer, String>comparing(i -> series[i]).thenComparing(i -> times[i]));
        target.newest = Math.max(target.newest, Arrays.stream(times).max().orElse(Long.MIN_VALUE));
        Collection<BoundStatement> batch = new ArrayList<>();
        for (int i = 0; i < order.length; i++) {
            int row = order[i];
            long part = part(times[row]);
            if (batch.isEmpty() && target.parts.add(part + " " + series[row])) {
                send(target.part.boundStatementBuilder().setString(0, series[row]).setBytesUnsafe(1, bytes(part)).build());
            }
            BoundStatementBuilder bound = target.insert.get("").boundStatementBuilder()
                    .setString(0, series[row])
                    .setBytesUnsafe(1, bytes(part))
                    .setBytesUnsafe(2, bytes(times[row]))
                    .setLong(3 + vectors.size(), target.newest * 1000);
            set(bound, 3, vectors, row, false);
            batch.add(bound.build());
            boolean last = i + 1 == order.length || !series[order[i + 1]].equals(series[row]);
            if (last || batch.size() == BATCH_ROWS || part(times[order[i + 1]]) != part) {
                send(new BatchStatementBuilder(BatchType.UNLOGGED).addStatements(List.copyOf(batch)).build());
                batch.clear();
            }
            if (last) {
                BoundStatementBuilder newest = target.latest.get("").boundStatementBuilder()
                        .setString(0, series[row])
                        .setBytesUnsafe(1, bytes(times[row]))
                        .setLong(2 + vectors.size(), times[row] * 1000);
                set(newest, 2, vectors, row, true);
                send(newest.build());
            }
        }
    }

    /** Writes what is in memory to files, and waits until the server has no more to compact. */
    @Override
    public void maintain() throws Exception {
        try (JMXConnector connector = connect()) {
            MBeanServerConnection server = connector.getMBeanServerConnection();
            server.invoke(new ObjectName("org.apache.cassandra.db:type=StorageService"), "forceKeyspaceFlush",
                    new Object[] {keyspace, new String[0]}, new String[] {String.class.getName(), String[].class.getName()});
            ObjectName pending = new ObjectName("org.apache.cassandra.metrics:type=Compaction,name=PendingTasks");
            ObjectName manager = new ObjectName("org.apache.cassandra.db:type=CompactionManager");
            for (int idle = 0; idle < 3; ) {
                boolean busy = ((Number) server.getAttribute(pending, "Value")).longValue() > 0
                        || !((List<?>) server.getAttribute(manager, "Compactions")).isEmpty();
                idle = busy ? 0 : idle + 1;
                Thread.sleep(500);
            }
        }
    }

    @Override
    public long currentBytes() throws Exception {
        try (JMXConnector connector = connect()) {
            ObjectName used = new ObjectName("org.apache.cassandra.metrics:type=Keyspace,keyspace=" + keyspace + ",name=LiveDiskSpaceUsed");
            return ((Number) connector.getMBeanServerConnection().getAttribute(used, "Value")).longValue();
        }
    }

    private JMXConnector connect() throws Exception {
        return JMXConnectorFactory.connect(new JMXServiceURL("service:jmx:rmi:///jndi/rmi://" + jmx + "/jmxrmi"));
    }

    @Override
    public void close() {
        session.close();
    }
}
