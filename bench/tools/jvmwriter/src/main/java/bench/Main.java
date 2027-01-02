package bench;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.BufferedReader;
import java.io.FileInputStream;
import java.io.InputStreamReader;
import java.io.PrintStream;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowStreamReader;

/** Reads commands from standard input, one JSON object a line, and answers each with a line (timebench/jvm.py). */
public final class Main {
    private static final ObjectMapper JSON = new ObjectMapper();

    public static void main(String[] args) throws Exception {
        PrintStream answers = System.out;
        System.setOut(System.err); // what libraries print doesn't get between the answers
        BufferedReader commands = new BufferedReader(new InputStreamReader(System.in));
        try (RootAllocator allocator = new RootAllocator()) {
            Tables tables = null;
            for (String line = commands.readLine(); line != null; line = commands.readLine()) {
                ObjectNode answer = JSON.createObjectNode();
                try {
                    JsonNode command = JSON.readTree(line);
                    if (command.get("op").asText().equals("open")) {
                        tables = open(command);
                    } else {
                        run(command, tables, allocator, answer);
                    }
                    answer.put("ok", true);
                } catch (Throwable error) {
                    error.printStackTrace();
                    answer.put("error", error.toString());
                }
                answers.println(JSON.writeValueAsString(answer));
                answers.flush();
            }
            if (tables != null) {
                tables.close();
            }
        }
    }

    private static Tables open(JsonNode command) throws Exception {
        Map<String, String> options = new HashMap<>();
        command.get("options").properties().forEach(e -> options.put(e.getKey(), e.getValue().asText()));
        String root = command.get("root").asText();
        boolean tuned = command.get("tuned").asBoolean();
        String format = command.get("format").asText();
        return switch (format) {
            case "cassandra" -> new CassandraTables(tuned, options);
            case "hudi" -> new HudiTables(root, tuned, options);
            case "paimon" -> new PaimonTables(root, tuned, options);
            default -> throw new IllegalArgumentException("no such format: " + format);
        };
    }

    private static void run(JsonNode command, Tables tables, RootAllocator allocator, ObjectNode answer) throws Exception {
        String op = command.get("op").asText();
        if (op.equals("maintain")) {
            tables.maintain();
            return;
        }
        if (op.equals("current_bytes")) {
            answer.put("bytes", tables.currentBytes());
            return;
        }
        String table = command.get("table").asText();
        try (FileInputStream file = new FileInputStream(command.get("file").asText());
                ArrowStreamReader reader = new ArrowStreamReader(file, allocator)) {
            VectorSchemaRoot root = reader.getVectorSchemaRoot();
            switch (op) {
                case "create" -> {
                    List<String> key = new ArrayList<>();
                    command.get("series_key").forEach(c -> key.add(c.asText()));
                    JsonNode time = command.get("time_column");
                    tables.create(
                            new Tables.Spec(table, key, time.isNull() ? null : time.asText(), command.get("dedup").asBoolean()),
                            root.getSchema());
                }
                case "append" -> tables.append(table, new Tables.Batches() {
                    @Override
                    public VectorSchemaRoot root() {
                        return root;
                    }

                    @Override
                    public boolean next() throws Exception {
                        return reader.loadNextBatch();
                    }
                });
                default -> throw new IllegalArgumentException("no such command: " + op);
            }
        }
    }
}
