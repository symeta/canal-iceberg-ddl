package poc.ddl;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.flink.CatalogLoader;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * DDL 策略算子，按上游表 keyBy。
 *
 * <p>表级 DDL（删表、清空、改名）在这里拦截。列变更不解析 ALTER 语句，而是对比每条数据消息自带的字段和类型，算出数仓表
 * 应有的结构，先改好 Iceberg 表，再把数据按数仓列名发到干净 topic。这里不写任何表数据，落表由 Flink SQL 完成。
 */
public class DdlPolicyFunction extends KeyedProcessFunction<String, RawEvent, String> {
  public static final OutputTag<AuditEvent> AUDIT = new OutputTag<AuditEvent>("audit") {};

  private static final Logger LOG = LoggerFactory.getLogger(DdlPolicyFunction.class);
  private static final Pattern PARTITION_DDL =
      Pattern.compile("\\b(drop|truncate)\\s+(sub)?partition\\b", Pattern.CASE_INSENSITIVE);
  private static final ObjectMapper JSON = new ObjectMapper();

  private final DdlPolicy policy;
  private final CatalogLoader catalogLoader;
  private final String odsDb;

  private transient ValueState<String> tableState;
  private transient Catalog catalog;
  private transient int auditSeq;

  public DdlPolicyFunction(DdlPolicy policy, CatalogLoader catalogLoader, String odsDb) {
    this.policy = policy;
    this.catalogLoader = catalogLoader;
    this.odsDb = odsDb;
  }

  @Override
  public void open(OpenContext ctx) {
    tableState = getRuntimeContext().getState(new ValueStateDescriptor<>("table-state", String.class));
    catalog = catalogLoader.loadCatalog();
  }

  @Override
  public void processElement(RawEvent e, Context ctx, Collector<String> out) throws Exception {
    auditSeq = 0;
    if (e.type.equals(ParseFunction.PARSE_ERROR)) {
      audit(ctx, e, "PARSE_ERROR", "SKIPPED", true, "消息不是合法的 Canal JSON，原文在 raw 表", "");
      return;
    }
    CanalMessage m = CanalMessage.parse(e.payload);
    TableState st = load(m);
    String token = policy.resumeToken(m.key());
    if (!token.equals(st.resumeToken)) {
      if (st.paused) {
        audit(ctx, e, "RESUME", "RESUMED", true, "resume_token=" + token + "；暂停期间的数据需从 raw 表重放", "");
      }
      st.paused = false;
      st.dropped = false;
      st.pk.clear();
      st.resumeToken = token;
      tableState.update(st.toJson());
    }
    if (m.ddl) {
      handleDdl(m, e, st, ctx);
    } else if (!st.paused && (m.type.equals("INSERT") || m.type.equals("UPDATE") || m.type.equals("DELETE"))) {
      handleData(m, e, st, ctx, out);
    }
  }

  // ---------- 表级 DDL ----------

  private void handleDdl(CanalMessage m, RawEvent e, TableState st, Context ctx) throws Exception {
    switch (m.type) {
      case "ERASE":
        st.dropped = true;
        tableAction("DROP_TABLE", "drop_table", "上游已删表，数仓表和数据保留", m, e, st, ctx);
        break;
      case "TRUNCATE":
        tableAction("TRUNCATE_TABLE", "truncate_table", "上游已清空，数仓数据保留", m, e, st, ctx);
        break;
      case "RENAME":
        tableAction("RENAME_TABLE", "rename_table", "上游表改名，需人工确认后续写入哪张表", m, e, st, ctx);
        break;
      case "CREATE":
        if (st.dropped) {
          tableAction("RECREATE_TABLE", "recreate_table", "删表后又建同名表，主键可能和旧数据冲突", m, e, st, ctx);
          st.dropped = false;
        } else {
          audit(ctx, e, "CREATE_TABLE", "LOGGED", false, "数仓表在第一条数据到达时创建", m.sql);
        }
        break;
      case "ALTER":
        if (PARTITION_DDL.matcher(m.sql).find()) {
          tableAction("DROP_PARTITION", "truncate_table", "上游清理分区，数仓历史保留", m, e, st, ctx);
        } else {
          audit(ctx, e, "ALTER_TABLE", "LOGGED", false, "列变更在下一条数据到达时按策略处理", m.sql);
        }
        break;
      default:
        audit(ctx, e, m.type, "LOGGED", false, "与数仓结构无关", m.sql);
    }
    tableState.update(st.toJson());
  }

  private void tableAction(
      String event, String key, String detail, CanalMessage m, RawEvent e, TableState st, Context ctx) {
    String action = policy.action(m.key(), key);
    boolean pause = action.equals(DdlPolicy.PAUSE);
    st.paused |= pause;
    audit(ctx, e, event, pause ? "PAUSED" : "IGNORED", !action.equals(DdlPolicy.IGNORE), detail, m.sql);
  }

  // ---------- 数据和列变更 ----------

  private void handleData(CanalMessage m, RawEvent e, TableState st, Context ctx, Collector<String> out)
      throws Exception {
    if (m.pkNames.isEmpty() || (!st.pk.isEmpty() && !new HashSet<>(st.pk).equals(new HashSet<>(m.pkNames)))) {
      String why = m.pkNames.isEmpty() ? "表没有主键，无法 upsert" : "主键由 " + st.pk + " 变为 " + m.pkNames;
      pause(st, ctx, e, "PRIMARY_KEY", why);
      return;
    }

    TableState next = st.copy();
    next.pk = new ArrayList<>(m.pkNames);
    boolean newTable = st.columns.isEmpty();
    List<String[]> changes = new ArrayList<>(); // event, action, alert, detail
    Map<String, String> target = new HashMap<>(); // 上游列 → 数仓列
    Set<String> known = new HashSet<>();

    for (Map.Entry<String, String> c : m.mysqlType.entrySet()) {
      String col = c.getKey();
      Type.PrimitiveType type;
      try {
        type = TypeMapper.fromMysql(c.getValue());
      } catch (IllegalArgumentException ex) {
        pause(st, ctx, e, "UNKNOWN_TYPE", "列 " + col + "：" + ex.getMessage());
        return;
      }
      boolean isPk = m.pkNames.contains(col);
      List<String> versions = versions(next.columns.keySet(), col, m.mysqlType.keySet());
      known.addAll(versions);

      if (versions.isEmpty()) {
        if (!newTable && policy.action(m.key(), "add_column").equals(DdlPolicy.IGNORE_ALERT)) {
          if (next.ignored.add(col)) {
            changes.add(new String[] {"ADD_COLUMN", "IGNORED", "true", col + " " + type + "，按策略不同步"});
          }
          continue;
        }
        next.columns.put(col, type.toString());
        target.put(col, col);
        if (!newTable) {
          changes.add(new String[] {"ADD_COLUMN", "APPLIED", "false", "新增列 " + col + " " + type});
        }
        continue;
      }

      String cur = versions.get(versions.size() - 1);
      Type.PrimitiveType curType = TypeMapper.parseType(next.columns.get(cur));
      if (TypeMapper.fits(type, curType)) {
        target.put(col, cur);
        continue;
      }
      boolean widen = TypeMapper.fits(curType, type);
      if (widen && policy.action(m.key(), "widen_type").equals(DdlPolicy.APPLY)) {
        next.columns.put(cur, type.toString());
        target.put(col, cur);
        changes.add(new String[] {"WIDEN_TYPE", "APPLIED", "false", cur + "：" + curType + " → " + type});
        continue;
      }
      String change = cur + "：" + curType + " → " + type;
      if (isPk || (!widen && policy.action(m.key(), "incompatible_type").equals(DdlPolicy.PAUSE))) {
        pause(st, ctx, e, "INCOMPATIBLE_TYPE", change);
        return;
      }
      String added = nextVersion(col, next.columns.keySet(), m.mysqlType.keySet());
      next.columns.put(added, type.toString());
      target.put(col, added);
      known.add(added);
      changes.add(new String[] {"INCOMPATIBLE_TYPE", "VERSIONED", "true", change + "，原列不动，新数据写入 " + added});
    }

    next.missing.removeAll(known);
    for (String col : next.columns.keySet()) {
      if (!known.contains(col) && !target.containsValue(col) && next.missing.add(col)) {
        changes.add(new String[] {"DROP_COLUMN", "KEPT", "true", "上游不再提供列 " + col + "，数仓保留，新写入为 NULL"});
      }
    }

    if (!next.columns.equals(st.columns)) {
      // 必须先改表再发数据：SQL 作业靠改表时间判断要从哪里重读
      TableDdl.apply(catalog, TableIdentifier.of(odsDb, tableName(m)), next.columns, next.pk);
    }

    for (String[] c : changes) {
      audit(ctx, e, c[0], c[1], Boolean.parseBoolean(c[2]), c[3], "");
    }
    String before = st.toJson();
    String after = next.toJson();
    if (!before.equals(after)) {
      tableState.update(after);
    }
    emit(m, e, next, target, ctx, out);
  }

  /** 每行输出一条 Canal 格式的消息，列名和值已换成数仓的。 */
  private void emit(
      CanalMessage m, RawEvent e, TableState st, Map<String, String> target, Context ctx, Collector<String> out)
      throws Exception {
    for (int i = 0; i < m.data.size(); i++) {
      Map<String, String> row = m.data.get(i);
      Map<String, String> old = i < m.old.size() ? m.old.get(i) : Map.of();
      List<String> messages = new ArrayList<>();
      try {
        Map<String, String> data = convert(row, st, target);
        if (!m.type.equals("UPDATE")) {
          messages.add(message(m, st, m.type, data, null));
        } else if (m.pkNames.stream().anyMatch(old::containsKey)) {
          Map<String, String> before = new HashMap<>(row);
          before.putAll(old);
          messages.add(message(m, st, "DELETE", convert(before, st, target), null)); // 主键被修改：先删旧主键
          messages.add(message(m, st, "INSERT", data, null));
        } else {
          Map<String, String> before = new LinkedHashMap<>();
          for (Map.Entry<String, String> o : old.entrySet()) {
            String col = target.get(o.getKey());
            if (col != null) {
              before.put(col, TypeMapper.toJson(TypeMapper.parseType(st.columns.get(col)), o.getValue()));
            }
          }
          messages.add(message(m, st, "UPDATE", data, before));
        }
      } catch (RuntimeException ex) {
        audit(ctx, e, "ROW_ERROR", "SKIPPED", true, "第 " + (i + 1) + " 行无法转换：" + ex.getMessage(), "");
        continue;
      }
      messages.forEach(out::collect);
    }
  }

  private static Map<String, String> convert(Map<String, String> row, TableState st, Map<String, String> target) {
    Map<String, String> r = new LinkedHashMap<>();
    st.columns.keySet().forEach(c -> r.put(c, null));
    target.forEach((src, col) -> {
      String v = TypeMapper.toJson(TypeMapper.parseType(st.columns.get(col)), row.get(src));
      if (v == null && st.pk.contains(col)) {
        throw new IllegalArgumentException("主键 " + col + " 为空");
      }
      r.put(col, v);
    });
    return r;
  }

  private static String message(
      CanalMessage m, TableState st, String type, Map<String, String> data, Map<String, String> old) throws Exception {
    Map<String, Object> r = new LinkedHashMap<>();
    r.put("database", m.database);
    r.put("table", m.table);
    r.put("type", type);
    r.put("isDdl", false);
    r.put("es", m.es);
    r.put("ts", m.es);
    r.put("pkNames", st.pk);
    r.put("data", List.of(data));
    r.put("old", old == null ? null : List.of(old));
    return JSON.writeValueAsString(r);
  }

  private void pause(TableState st, Context ctx, RawEvent e, String event, String detail) throws Exception {
    st.paused = true;
    tableState.update(st.toJson());
    audit(ctx, e, event, "PAUSED", true, detail, "");
  }

  /** 某个上游列对应的数仓列，按版本从旧到新：amount、amount_v2、amount_v3。 */
  private static List<String> versions(Collection<String> columns, String col, Collection<String> sourceCols) {
    List<String> r = new ArrayList<>();
    if (columns.contains(col)) {
      r.add(col);
      for (int v = 2; v < 100; v++) {
        String name = col + "_v" + v;
        if (columns.contains(name) && !sourceCols.contains(name)) {
          r.add(name);
        }
      }
    }
    return r;
  }

  private static String nextVersion(String col, Collection<String> columns, Collection<String> sourceCols) {
    int v = 2;
    while (columns.contains(col + "_v" + v) || sourceCols.contains(col + "_v" + v)) {
      v++;
    }
    return col + "_v" + v;
  }

  static String tableName(CanalMessage m) {
    return m.database + "_" + m.table;
  }

  /** 没有状态时（例如不带快照启动）以数仓现有表结构为准。 */
  private TableState load(CanalMessage m) throws Exception {
    String s = tableState.value();
    if (s != null) {
      return TableState.fromJson(s);
    }
    TableState st = new TableState();
    st.resumeToken = policy.resumeToken(m.key());
    TableIdentifier id = TableIdentifier.of(odsDb, tableName(m));
    if (!m.table.isEmpty() && catalog.tableExists(id)) {
      Table t = catalog.loadTable(id);
      for (Types.NestedField f : t.schema().columns()) {
        st.columns.put(f.name(), f.type().toString());
      }
      st.pk.addAll(t.schema().identifierFieldNames());
    }
    return st;
  }

  private void audit(Context ctx, RawEvent e, String event, String action, boolean alert, String detail, String sql) {
    AuditEvent a = new AuditEvent();
    a.auditId = e.topic + "-" + e.partition + "-" + e.offset + "-" + auditSeq++;
    a.eventMs = e.eventMs > 0 ? e.eventMs : e.ingestMs;
    a.sourceTable = e.tableKey;
    a.event = event;
    a.action = action;
    a.alert = alert;
    a.detail = detail;
    a.ddlSql = sql;
    a.kafkaTopic = e.topic;
    a.kafkaPartition = e.partition;
    a.kafkaOffset = e.offset;
    ctx.output(AUDIT, a);
    if (alert) {
      LOG.warn("DDL_ALERT table={} event={} action={} offset={} detail={}", e.tableKey, event, action, e.offset, detail);
    } else {
      LOG.info("DDL_AUDIT table={} event={} action={} offset={} detail={}", e.tableKey, event, action, e.offset, detail);
    }
  }
}
