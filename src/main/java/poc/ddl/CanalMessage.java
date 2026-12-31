package poc.ddl;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/** Canal FlatMessage（canal.mq.flatMessage=true）。库、表、列名统一转小写，因为 Glue 只认小写。 */
public class CanalMessage {
  private static final ObjectMapper JSON = new ObjectMapper();

  public String database;
  public String table;
  public String type;
  public boolean ddl;
  public String sql;
  public long es;
  public List<String> pkNames = new ArrayList<>();
  public Map<String, String> mysqlType = new LinkedHashMap<>();
  public List<Map<String, String>> data = new ArrayList<>();
  public List<Map<String, String>> old = new ArrayList<>();

  public String key() {
    return database + "." + table;
  }

  public static CanalMessage parse(String payload) throws Exception {
    JsonNode n = JSON.readTree(payload);
    if (n == null || !n.hasNonNull("type") || !n.hasNonNull("database")) {
      throw new IllegalArgumentException("不是 Canal flatMessage：缺少 type 或 database");
    }
    CanalMessage m = new CanalMessage();
    m.database = lower(n.get("database").asText());
    m.table = lower(n.path("table").asText(""));
    m.type = n.get("type").asText().toUpperCase(Locale.ROOT);
    m.ddl = n.path("isDdl").asBoolean(false);
    m.sql = n.path("sql").asText("");
    m.es = n.path("es").asLong(0);
    n.path("pkNames").forEach(x -> m.pkNames.add(lower(x.asText())));
    m.mysqlType.putAll(map(n.path("mysqlType")));
    n.path("data").forEach(x -> m.data.add(map(x)));
    n.path("old").forEach(x -> m.old.add(map(x)));
    return m;
  }

  private static Map<String, String> map(JsonNode n) {
    Map<String, String> r = new LinkedHashMap<>();
    n.fields().forEachRemaining(
        e -> r.put(lower(e.getKey()), e.getValue().isNull() ? null : e.getValue().asText()));
    return r;
  }

  private static String lower(String s) {
    return s.toLowerCase(Locale.ROOT);
  }
}
