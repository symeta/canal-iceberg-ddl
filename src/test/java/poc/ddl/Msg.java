package poc.ddl;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/** 构造 Canal 消息。 */
final class Msg {
  static final ObjectMapper JSON = new ObjectMapper();

  private Msg() {}

  static List<Path> scenarios() throws Exception {
    try (var s = Files.list(Path.of("demo/scenarios"))) {
      return s.sorted().collect(Collectors.toList());
    }
  }

  static List<String> all() throws Exception {
    List<String> r = new ArrayList<>();
    for (Path p : scenarios()) {
      r.addAll(Files.readAllLines(p));
    }
    return r;
  }

  /** cols 形如 "id:bigint=1"。第一列是主键。 */
  static String dml(String table, String type, String... cols) throws Exception {
    return dmlFull(table, type, null, cols[0].split(":")[0], cols);
  }

  static String dmlFull(String table, String type, Map<String, String> old, String pk, String... cols) throws Exception {
    Map<String, String> types = new LinkedHashMap<>();
    Map<String, String> row = new LinkedHashMap<>();
    for (String c : cols) {
      String[] kv = c.split("[:=]", 3);
      types.put(kv[0], kv[1]);
      row.put(kv[0], kv[2]);
    }
    Map<String, Object> m = new LinkedHashMap<>();
    m.put("database", "trade");
    m.put("table", table);
    m.put("type", type);
    m.put("isDdl", false);
    m.put("es", 1767000000000L);
    m.put("pkNames", pk == null ? null : Arrays.asList(pk.split(",")));
    m.put("mysqlType", types);
    m.put("data", List.of(row));
    m.put("old", old == null ? null : List.of(old));
    return JSON.writeValueAsString(m);
  }

  static String ddl(String table, String type, String sql) throws Exception {
    return JSON.writeValueAsString(Map.of("database", "trade", "table", table, "type", type, "isDdl", true, "sql", sql, "es", 1L));
  }
}
