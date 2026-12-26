package bench;

import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.TimeStampMicroTZVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.hadoop.conf.Configuration;
import org.apache.hudi.client.HoodieJavaWriteClient;
import org.apache.hudi.client.common.HoodieJavaEngineContext;
import org.apache.hudi.common.config.HoodieMetadataConfig;
import org.apache.hudi.common.engine.EngineType;
import org.apache.hudi.common.model.HoodieAvroRecord;
import org.apache.hudi.common.model.HoodieBaseFile;
import org.apache.hudi.common.model.HoodieKey;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.model.OverwriteWithLatestAvroPayload;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.view.FileSystemViewManager;
import org.apache.hudi.common.table.view.HoodieTableFileSystemView;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.storage.StorageConfiguration;
import org.apache.hudi.storage.hadoop.HadoopStorageConfiguration;

/**
 * Hudi tables, written with Hudi's Java client, which its Kafka Connect sink uses too.
 *
 * <p>Default: copy-on-write tables, and the operation that fits the rows: insert, or upsert for rows that may come again.
 * Tuned, as its docs say for streams of small commits: day partitions, merge-on-read tables with compaction for upserts,
 * and bulk inserts with clustering by series and time for rows that come once.
 */
final class HudiTables implements Tables {
    private static final String DAY = "_day";
    private static final long DAY_US = 86_400_000_000L;

    private final String root;
    private final boolean tuned;
    private final StorageConfiguration<Configuration> storage;
    private final Map<String, Open> open = new HashMap<>();

    HudiTables(String root, boolean tuned, Map<String, String> options) {
        this.root = root.replaceFirst("^s3://", "s3a://");
        this.tuned = tuned;
        Configuration hadoop = new Configuration();
        options.forEach(hadoop::set);
        this.storage = new HadoopStorageConfiguration(hadoop);
    }

    /** A table with its writer. */
    private final class Open implements AutoCloseable {
        final Spec spec;
        final Schema schema;
        final HoodieJavaWriteClient<OverwriteWithLatestAvroPayload> client;
        long rows; // written so far: the key of a row in a table without one, as Hudi's Spark writer makes them up

        Open(Spec spec, Schema schema) {
            this.spec = spec;
            this.schema = schema;
            Properties set = new Properties();
            if (partitioned(spec) && !spec.dedup()) {
                set.setProperty("hoodie.clustering.inline", "true");
                set.setProperty("hoodie.clustering.inline.max.commits", "100");
                set.setProperty("hoodie.clustering.plan.strategy.sort.columns", String.join(",", key(spec)));
            }
            if (partitioned(spec) && spec.dedup()) {
                set.setProperty("hoodie.compact.inline", "true");
                set.setProperty("hoodie.compact.inline.max.delta.commits", "100");
            }
            HoodieWriteConfig config = HoodieWriteConfig.newBuilder()
                    .withEngineType(EngineType.JAVA)
                    .withPath(path(spec.name()))
                    .forTable(spec.name())
                    .withSchema(schema.toString())
                    .withProperties(set)
                    .build();
            client = new HoodieJavaWriteClient<>(new HoodieJavaEngineContext(storage), config);
        }

        @Override
        public void close() {
            client.close();
        }
    }

    private String path(String table) {
        return root + "/" + table;
    }

    private boolean partitioned(Spec spec) {
        return tuned && spec.timeColumn() != null;
    }

    private static List<String> key(Spec spec) {
        List<String> key = new ArrayList<>(spec.seriesKey());
        if (spec.timeColumn() != null) {
            key.add(spec.timeColumn());
        }
        return key;
    }

    @Override
    public void create(Spec spec, org.apache.arrow.vector.types.pojo.Schema arrow) throws Exception {
        SchemaBuilder.FieldAssembler<Schema> fields = SchemaBuilder.record(spec.name()).namespace("bench").fields();
        for (Field field : arrow.getFields()) {
            fields = fields.name(field.getName()).type(Schema.createUnion(Schema.create(Schema.Type.NULL), type(field)))
                    .withDefault(null);
        }
        if (partitioned(spec)) {
            fields = fields.requiredString(DAY);
        }
        Schema schema = fields.endRecord();
        HoodieTableMetaClient.TableBuilder table = HoodieTableMetaClient.newTableBuilder()
                .setTableType(partitioned(spec) && spec.dedup() ? HoodieTableType.MERGE_ON_READ : HoodieTableType.COPY_ON_WRITE)
                .setTableName(spec.name())
                .setTableCreateSchema(schema.toString());
        if (!key(spec).isEmpty()) {
            table.setRecordKeyFields(String.join(",", key(spec)));
        }
        if (partitioned(spec)) {
            table.setPartitionFields(DAY);
            table.setKeyGeneratorClassProp("org.apache.hudi.keygen.ComplexAvroKeyGenerator");
        } else {
            table.setKeyGeneratorClassProp("org.apache.hudi.keygen.NonpartitionedAvroKeyGenerator");
        }
        table.initTable(storage, path(spec.name()));
        open.put(spec.name(), new Open(spec, schema));
    }

    private static Schema type(Field field) {
        ArrowType type = field.getType();
        if (type instanceof ArrowType.Int i) {
            return Schema.create(i.getBitWidth() == 64 ? Schema.Type.LONG : Schema.Type.INT);
        }
        if (type instanceof ArrowType.FloatingPoint f) {
            return Schema.create(f.getPrecision() == FloatingPointPrecision.DOUBLE ? Schema.Type.DOUBLE : Schema.Type.FLOAT);
        }
        if (type instanceof ArrowType.Bool) {
            return Schema.create(Schema.Type.BOOLEAN);
        }
        if (type instanceof ArrowType.Utf8) {
            return Schema.create(Schema.Type.STRING);
        }
        if (type instanceof ArrowType.Timestamp) {
            return LogicalTypes.timestampMicros().addToSchema(Schema.create(Schema.Type.LONG));
        }
        throw new IllegalArgumentException("no Hudi type for " + field);
    }

    private static Object value(FieldVector vector, int row) {
        if (vector.isNull(row)) {
            return null;
        }
        if (vector instanceof VarCharVector v) {
            return new String(v.get(row), java.nio.charset.StandardCharsets.UTF_8);
        }
        if (vector instanceof TimeStampMicroTZVector v) {
            return v.get(row);
        }
        if (vector instanceof BigIntVector v) {
            return v.get(row);
        }
        if (vector instanceof BitVector v) {
            return v.get(row) == 1;
        }
        return vector.getObject(row); // INT, FLOAT, and DOUBLE are boxed as Avro wants them
    }

    @Override
    public void append(String table, Batches batches) throws Exception {
        Open to = open.get(table);
        List<String> key = key(to.spec);
        List<HoodieRecord<OverwriteWithLatestAvroPayload>> records = new ArrayList<>();
        while (batches.next()) {
            VectorSchemaRoot root = batches.root();
            List<FieldVector> vectors = root.getFieldVectors();
            FieldVector time = partitioned(to.spec) ? root.getVector(to.spec.timeColumn()) : null;
            for (int i = 0; i < root.getRowCount(); i++) {
                GenericRecord row = new GenericData.Record(to.schema);
                for (int c = 0; c < vectors.size(); c++) {
                    row.put(c, value(vectors.get(c), i));
                }
                String day = "";
                if (time != null) {
                    day = LocalDate.ofEpochDay(Math.floorDiv(((TimeStampMicroTZVector) time).get(i), DAY_US)).toString();
                    row.put(DAY, day);
                }
                StringBuilder id = new StringBuilder();
                for (String column : key) {
                    id.append(id.isEmpty() ? "" : ",").append(column).append(':').append(row.get(column));
                }
                to.rows++;
                if (key.isEmpty()) {
                    id.append(to.rows);
                }
                records.add(new HoodieAvroRecord<>(
                        new HoodieKey(id.toString(), day), new OverwriteWithLatestAvroPayload(Option.of(row))));
            }
        }
        String instant = to.client.startCommit();
        var written = to.spec.dedup()
                ? to.client.upsert(records, instant)
                : partitioned(to.spec) ? to.client.bulkInsert(records, instant) : to.client.insert(records, instant);
        for (var status : written) {
            if (status.hasErrors()) {
                throw new IllegalStateException("Hudi couldn't write rows of " + table + ": " + status.getErrors());
            }
        }
        to.client.commit(instant, written);
    }

    @Override
    public void maintain() {
        for (Open table : open.values()) {
            if (!partitioned(table.spec)) {
                continue; // inserts merge small files, and nothing else is on by default
            }
            Option<String> instant = table.spec.dedup()
                    ? table.client.scheduleCompaction(Option.empty())
                    : table.client.scheduleClustering(Option.empty());
            if (instant.isPresent()) {
                if (table.spec.dedup()) {
                    table.client.compact(instant.get(), true);
                } else {
                    table.client.cluster(instant.get(), true);
                }
            }
            table.client.clean();
        }
    }

    /** The base files alone: the maintenance has merged the logs into them. */
    @Override
    public long currentBytes() {
        long bytes = 0;
        for (Open table : open.values()) {
            HoodieTableMetaClient meta =
                    HoodieTableMetaClient.builder().setConf(storage).setBasePath(path(table.spec.name())).build();
            try (HoodieTableFileSystemView files = FileSystemViewManager.createInMemoryFileSystemView(
                    new HoodieJavaEngineContext(storage), meta, HoodieMetadataConfig.newBuilder().build())) {
                files.loadAllPartitions();
                bytes += files.getLatestBaseFiles().mapToLong(HoodieBaseFile::getFileSize).sum();
            }
        }
        return bytes;
    }

    @Override
    public void close() {
        open.values().forEach(Open::close);
    }
}
