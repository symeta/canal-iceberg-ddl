package poc.ddl;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.TreeSet;

/** 每张上游表的状态，以 JSON 存进 Flink state，方便以后加字段。 */
public class TableState {
  private static final ObjectMapper JSON = new ObjectMapper();

  public boolean paused;
  public boolean dropped;
  public String resumeToken = "";
  public List<String> pk = new ArrayList<>();
  /** 数仓表的列：列名 → Iceberg 类型。只增不减。 */
  public LinkedHashMap<String, String> columns = new LinkedHashMap<>();
  /** 已经告警过、上游不再提供的列。 */
  public TreeSet<String> missing = new TreeSet<>();
  /** 按策略忽略的新列。 */
  public TreeSet<String> ignored = new TreeSet<>();

  public static TableState fromJson(String s) throws Exception {
    return JSON.readValue(s, TableState.class);
  }

  public String toJson() throws Exception {
    return JSON.writeValueAsString(this);
  }

  public TableState copy() throws Exception {
    return fromJson(toJson());
  }
}
