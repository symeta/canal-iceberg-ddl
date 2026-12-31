package poc.ddl;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.StatementSet;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.flink.FlinkCatalog;
import org.apache.iceberg.flink.FlinkSchemaUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** 作业 2（Flink SQL）：执行 sql/ 下的文件，把 Kafka 数据写进 Iceberg。这里只负责填占位符和提交，业务逻辑都在 SQL 里。 */
final class SqlJob {
  private static final Logger LOG = LoggerFactory.getLogger(SqlJob.class);
  private static final Pattern VAR = Pattern.compile("\\$\\{([a-z.]+)(?::([a-z0-9_]+))?}");

  /** 日志里隐藏密码类参数。 */
  private static final Pattern SECRET =
      Pattern.compile("('properties\\.[^']*(?:jaas|password|secret)[^']*'\\s*=\\s*)'(?:[^']|'')*'");

  private final Config c;
  private final String name;
  private final List<String> templates = new ArrayList<>();
  private final boolean append;

  /** 多个文件用逗号隔开时，合成一个 Flink 作业。 */
  SqlJob(Config c, String files) throws Exception {
    this.c = c;
    this.name = files.replace(".sql", "").replace(",", "+");
    for (String f : files.split(",")) {
      templates.add(Config.readText(c.need("sql.dir") + "/" + f));
    }
    long appends = templates.stream().filter(t -> t.startsWith("-- mode: append")).count();
    if (appends != 0 && appends != templates.size()) {
      throw new IllegalArgumentException("append 和 upsert 的 SQL 不能放在同一个作业：" + files);
    }
    this.append = appends > 0;
  }

  /** SQL 里引用的目标表。onlyColumns 为 true 时只算自动展开字段的表。 */
  private Set<TableIdentifier> tables(boolean onlyColumns) {
    Set<TableIdentifier> r = new LinkedHashSet<>();
    for (String t : templates) {
      render(t, k -> {
        String[] kv = k.split(":");
        if (kv.length == 2 && !(onlyColumns && kv[0].equals("startup"))) {
          r.add(table(kv[1]));
        }
        return "";
      });
    }
    return r;
  }

  private boolean ready(Catalog catalog) {
    return tables(false).stream().allMatch(catalog::tableExists);
  }

  /** 目标表由策略作业在收到上游建表 DDL 时创建，没建好就等。 */
  void awaitTables(Catalog catalog) throws InterruptedException {
    for (int i = 0; !ready(catalog); i++) {
      if (i % 12 == 0) {
        LOG.info("SQL 作业 {} 等待目标表创建：{}", name, tables(false));
      }
      Thread.sleep(5000);
    }
  }

  boolean usesTableColumns() {
    return !tables(true).isEmpty();
  }

  /** 引用的表的结构版本之和，任何一张表结构变化都会变大；表还没建好时返回 -1。 */
  long schemaVersion(Catalog catalog) {
    long sum = 0;
    for (TableIdentifier id : tables(true)) {
      try {
        Table t = catalog.loadTable(id);
        t.io().close(); // watcher 会反复调用，及时释放 S3 连接
        sum += t.schema().schemaId();
      } catch (NoSuchTableException e) {
        return -1;
      }
    }
    return sum;
  }

  /** 按当前表结构展开字段，不含读取起点。返回 null 表示目标表还没建好。结果变化就说明需要重启作业。 */
  String shape(Catalog catalog) {
    return ready(catalog)
        ? templates.stream().map(t -> render(t, k -> k.startsWith("startup") ? "" : value(k, catalog))).collect(Collectors.joining())
        : null;
  }

  JobClient start(Catalog catalog) throws Exception {
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(c.flink("sql-" + name, append));
    if (c.local) {
      env.setParallelism(1);
    }
    StreamTableEnvironment t = StreamTableEnvironment.create(env);
    t.getConfig().set("pipeline.name", "sql-" + name);
    t.getConfig().set("table.local-time-zone", "UTC");
    // 输入已按主键有序，不需要 Flink 额外用状态去整理顺序
    t.getConfig().set("table.exec.sink.upsert-materialize", "NONE");
    // 等价于 SQL 里的 CREATE CATALOG lake，这样 SQL 文件不用区分本地和 AWS
    t.registerCatalog("lake", new FlinkCatalog("lake", c.db("ods"), Namespace.empty(), c.catalog(), Map.of(), false, -1));

    StatementSet inserts = t.createStatementSet();
    for (String template : templates) {
      String sql = render(template, k -> value(k, catalog));
      LOG.info("提交 SQL 作业 {}：\n{}", name, SECRET.matcher(sql).replaceAll("$1'***'"));
      for (String s : statements(sql)) {
        if (s.regionMatches(true, 0, "INSERT", 0, 6)) {
          inserts.addInsertSql(s);
        } else {
          t.executeSql(s);
        }
      }
    }
    return inserts.execute().getJobClient().orElseThrow();
  }

  static List<String> statements(String sql) {
    String noComments = sql.lines().filter(l -> !l.trim().startsWith("--")).collect(Collectors.joining("\n"));
    List<String> r = new ArrayList<>();
    for (String s : noComments.split(";\\s*(\\n|$)")) {
      if (!s.isBlank()) {
        r.add(s.trim());
      }
    }
    return r;
  }

  private static String render(String template, Function<String, String> value) {
    // 注释里也会提到占位符，跳过
    return template.lines()
        .map(l -> l.trim().startsWith("--") ? l : VAR.matcher(l).replaceAll(
            m -> Matcher.quoteReplacement(value.apply(m.group(2) == null ? m.group(1) : m.group(1) + ":" + m.group(2)))))
        .collect(Collectors.joining("\n"));
  }

  private String value(String key, Catalog catalog) {
    if (key.startsWith("db.")) {
      return c.db(key.substring(3));
    }
    if (key.startsWith("topic.")) {
      return c.need(key);
    }
    if (key.equals("kafka.options")) {
      return c.kafka().entrySet().stream().map(e -> "'properties." + e.getKey() + "' = '" + e.getValue().toString().replace("'", "''") + "'")
          .sorted().collect(Collectors.joining(",\n  "));
    }
    if (key.equals("startup")) {
      return "'properties.group.id' = 'sql-raw',\n  'scan.startup.mode' = 'group-offsets',\n"
          + "  'properties.auto.offset.reset' = 'earliest'";
    }
    String[] kv = key.split(":");
    Table table = catalog.loadTable(table(kv[1]));
    switch (kv[0]) {
      case "columns":
        return table.schema().columns().stream()
            .map(f -> "`" + f.name() + "` " + FlinkSchemaUtil.convert(f.type()).copy(true).asSerializableString())
            .collect(Collectors.joining(",\n  "));
      case "names":
        return table.schema().columns().stream().map(f -> "`" + f.name() + "`").collect(Collectors.joining(", "));
      case "startup":
        try {
          return StartPosition.options(c, topicOf(kv[1]), kv[1], table);
        } catch (Exception e) {
          throw new IllegalStateException("计算 " + kv[1] + " 的读取起点失败", e);
        }
      default:
        throw new IllegalArgumentException("SQL 里有未知的占位符 ${" + key + "}");
    }
  }

  private String topicOf(String table) {
    return c.need(table.equals("audit") ? "topic.audit" : "topic.clean");
  }

  private TableIdentifier table(String name) {
    return name.equals("audit")
        ? TableIdentifier.of(c.db("ops"), SystemTables.AUDIT)
        : TableIdentifier.of(c.db("ods"), name);
  }
}
