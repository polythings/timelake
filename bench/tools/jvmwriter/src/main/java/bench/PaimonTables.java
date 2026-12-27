package bench;

import java.nio.file.Files;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.IntFunction;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.Float4Vector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.TimeStampMicroTZVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.paimon.append.AppendCompactCoordinator;
import org.apache.paimon.append.AppendCompactTask;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.operation.BaseAppendFileStoreWrite;
import org.apache.paimon.options.ExpireConfig;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.StreamTableCommit;
import org.apache.paimon.table.sink.StreamTableWrite;
import org.apache.paimon.table.sink.StreamWriteBuilder;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;

/**
 * Paimon tables in a filesystem catalog, written as a Flink sink writes them: one writer for the whole stream, and a
 * commit for each batch.
 *
 * <p>Rows that may arrive twice go to a primary key table with one bucket. Default: append tables as they are created,
 * and the compaction of small files. Tuned: partitions by day, one bucket whose files the writer keeps clustered by the
 * series key and the time while it writes, and deletion vectors for primary key tables; the maintenance compacts
 * every bucket fully and keeps one snapshot.
 */
final class PaimonTables implements Tables {
    /** The partition of a tuned table. Paimon has no partitions by an expression: it is a column of its own. */
    static final String DAY = "_day";

    private static final long DAY_US = 86_400_000_000L;

    private final Catalog catalog;
    private final boolean tuned;
    private final IOManager io;
    private final Map<String, Open> open = new HashMap<>();

    /** A table with its writer. */
    private final class Open implements AutoCloseable {
        final FileStoreTable table;
        final int time; // the index of the time column in a table with partitions, else -1
        final StreamTableWrite write;
        final StreamTableCommit commit;
        long next;

        Open(String name) throws Exception {
            table = (FileStoreTable) catalog.getTable(Identifier.create("bench", name));
            time = table.partitionKeys().isEmpty() ? -1 : table.rowType().getFieldIndex(table.options().get("bench.time"));
            StreamWriteBuilder builder = table.newStreamWriteBuilder();
            write = (StreamTableWrite) builder.newWrite().withIOManager(io);
            commit = builder.newCommit();
        }

        /** Commits what was written. The next identifier is higher, as Paimon asks for. */
        void commit(boolean waitForCompaction) throws Exception {
            commit.commit(next, write.prepareCommit(waitForCompaction, next));
            next++;
        }

        @Override
        public void close() throws Exception {
            write.close();
            commit.close();
        }
    }

    PaimonTables(String root, boolean tuned, Map<String, String> options) throws Exception {
        Options all = Options.fromMap(options);
        all.set("warehouse", root);
        this.catalog = CatalogFactory.createCatalog(CatalogContext.create(all));
        this.tuned = tuned;
        this.io = IOManager.create(Files.createTempDirectory("paimon").toString());
        catalog.createDatabase("bench", true);
    }

    private Open of(String table) throws Exception {
        Open found = open.get(table);
        if (found == null) {
            found = new Open(table);
            open.put(table, found);
        }
        return found;
    }

    @Override
    public void create(Spec spec, org.apache.arrow.vector.types.pojo.Schema arrow) throws Exception {
        Schema.Builder schema = Schema.newBuilder();
        for (Field field : arrow.getFields()) {
            boolean key = spec.dedup() && (spec.seriesKey().contains(field.getName()) || field.getName().equals(spec.timeColumn()));
            schema.column(field.getName(), key ? type(field).notNull() : type(field));
        }
        boolean days = tuned && spec.timeColumn() != null;
        List<String> order = new ArrayList<>(spec.seriesKey());
        if (days) {
            schema.column(DAY, DataTypes.DATE().notNull());
            schema.partitionKeys(DAY);
            schema.option("bench.time", spec.timeColumn());
        }
        if (spec.timeColumn() != null) {
            order.add(spec.timeColumn());
        }
        if (spec.dedup()) {
            List<String> key = new ArrayList<>(order);
            if (days) {
                key.add(DAY);
            }
            schema.primaryKey(key);
            schema.option("bucket", "1");
            if (tuned) {
                schema.option("deletion-vectors.enabled", "true");
            }
        } else if (days) {
            schema.option("bucket", "1");
            schema.option("bucket-key", String.join(",", spec.seriesKey()));
            schema.option("bucket-append-ordered", "false");
            schema.option("clustering.incremental", "true");
            schema.option("clustering.columns", String.join(",", order));
            schema.option("clustering.strategy", "order");
        }
        catalog.createTable(Identifier.create("bench", spec.name()), schema.build(), false);
    }

    private static DataType type(Field field) {
        ArrowType type = field.getType();
        if (type instanceof ArrowType.Int i) {
            return i.getBitWidth() == 64 ? DataTypes.BIGINT() : DataTypes.INT();
        }
        if (type instanceof ArrowType.FloatingPoint f) {
            return f.getPrecision() == FloatingPointPrecision.DOUBLE ? DataTypes.DOUBLE() : DataTypes.FLOAT();
        }
        if (type instanceof ArrowType.Bool) {
            return DataTypes.BOOLEAN();
        }
        if (type instanceof ArrowType.Utf8) {
            return DataTypes.STRING();
        }
        if (type instanceof ArrowType.Timestamp) {
            return DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(6);
        }
        throw new IllegalArgumentException("no Paimon type for " + field);
    }

    private static IntFunction<Object> values(FieldVector vector) {
        if (vector instanceof IntVector v) {
            return v::get;
        }
        if (vector instanceof BigIntVector v) {
            return v::get;
        }
        if (vector instanceof Float8Vector v) {
            return v::get;
        }
        if (vector instanceof Float4Vector v) {
            return v::get;
        }
        if (vector instanceof BitVector v) {
            return i -> v.get(i) == 1;
        }
        if (vector instanceof VarCharVector v) {
            return i -> BinaryString.fromBytes(v.get(i));
        }
        if (vector instanceof TimeStampMicroTZVector v) {
            return i -> Timestamp.fromMicros(v.get(i));
        }
        throw new IllegalArgumentException("no Paimon value from " + vector.getField());
    }

    @Override
    public void append(String table, Batches batches) throws Exception {
        Open to = of(table);
        while (batches.next()) {
            VectorSchemaRoot root = batches.root();
            List<FieldVector> vectors = root.getFieldVectors();
            int columns = vectors.size();
            List<IntFunction<Object>> values = new ArrayList<>();
            for (FieldVector vector : vectors) {
                values.add(values(vector));
            }
            for (int i = 0; i < root.getRowCount(); i++) {
                GenericRow row = new GenericRow(to.time < 0 ? columns : columns + 1);
                for (int c = 0; c < columns; c++) {
                    row.setField(c, vectors.get(c).isNull(i) ? null : values.get(c).apply(i));
                }
                if (to.time >= 0) {
                    long us = ((TimeStampMicroTZVector) vectors.get(to.time)).get(i);
                    row.setField(columns, (int) Math.floorDiv(us, DAY_US));
                }
                to.write.write(row);
            }
        }
        // With deletion vectors, rows can be read once the writer has compacted them, so it waits, as Flink's sink does.
        to.commit(to.table.coreOptions().prepareCommitWaitCompaction());
    }

    @Override
    public void maintain() throws Exception {
        for (String name : catalog.listTables("bench")) {
            Open to = of(name);
            if (to.table.bucketMode() == BucketMode.BUCKET_UNAWARE) {
                compactFiles(to);
            } else {
                // First the compactions that still run: a commit can't hold one and the full one that rewrites its files.
                to.commit(true);
                for (BinaryRow partition : to.table.newReadBuilder().newScan().listPartitions()) {
                    to.write.compact(partition, 0, true);
                }
                to.commit(true);
            }
            if (tuned) {
                ExpireConfig one = ExpireConfig.builder()
                        .snapshotRetainMax(1).snapshotRetainMin(1).snapshotTimeRetain(Duration.ZERO).build();
                to.table.newExpireSnapshots().config(one).expire();
            }
        }
    }

    @Override
    public long currentBytes() throws Exception {
        long bytes = 0;
        for (String name : catalog.listTables("bench")) {
            for (Split split : of(name).table.copyWithLatestSchema().newReadBuilder().newScan().plan().splits()) {
                bytes += ((DataSplit) split).dataFiles().stream().mapToLong(DataFileMeta::fileSize).sum();
            }
        }
        return bytes;
    }

    /** Merges the small files of a table without buckets, as {@code CALL sys.compact} does. */
    private void compactFiles(Open to) throws Exception {
        BaseAppendFileStoreWrite write = (BaseAppendFileStoreWrite) to.table.store().newWrite("compact");
        write.withIOManager(io);
        List<CommitMessage> done = new ArrayList<>();
        AppendCompactCoordinator coordinator = new AppendCompactCoordinator(to.table, false);
        for (AppendCompactTask task : coordinator.run()) {
            done.add(task.doCompact(to.table, write));
        }
        write.close();
        if (!done.isEmpty()) {
            to.commit.commit(to.next++, done);
        }
    }

    @Override
    public void close() throws Exception {
        for (Open table : open.values()) {
            table.close();
        }
        io.close();
        catalog.close();
    }
}
