package bench;

import java.util.List;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.Schema;

/** The tables of one system. */
interface Tables extends AutoCloseable {
    /** What the benchmark says of a table: its series key, its time column (null for a dimension table), whether rows repeat. */
    record Spec(String name, List<String> seriesKey, String timeColumn, boolean dedup) {}

    void create(Spec spec, Schema schema) throws Exception;

    /** Commits the rows of the batches, which come one after another in the same root. */
    void append(String table, Batches batches) throws Exception;

    void maintain() throws Exception;

    /** The bytes of the data files that the tables' newest versions have. */
    long currentBytes() throws Exception;

    /** The next batch in the root, until there is none. */
    interface Batches {
        VectorSchemaRoot root() throws Exception;

        boolean next() throws Exception;
    }
}
