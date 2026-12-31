package poc.ddl;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.Types;

/**
 * 演示用：打印 Iceberg 表的结构和数据。
 *
 * <p>参数：配置文件 库.表 [排序列] [要显示的列,...]，或 配置文件 step 起始offset（等消息全部入湖后打印结果）。
 */
public final class Inspect {
  private Inspect() {}

  public static void main(String[] args) throws Exception {
    Config c = Config.file(args[0]);
    Catalog catalog = c.catalog().loadCatalog();
    if (args[1].equals("step")) {
      step(c, catalog, Long.parseLong(args[2]));
      return;
    }
    show(c, catalog, args[1], args.length > 2 ? args[2] : null, args.length > 3 ? args[3] : null, 0);
  }

  /** 等已发送的消息全部落表，再打印订单表和从 from 开始的审计记录。 */
  private static void step(Config c, Catalog catalog, long from) throws Exception {
    try {
      Progress.await(c, Long.parseLong(c.props.getProperty("step.timeout.seconds", "90")));
    } catch (IllegalStateException e) {
      System.out.println("等待超时，请检查作业状态和日志");
      System.exit(1);
    }
    System.out.println("数仓表 " + c.db("ods") + ".trade_orders：");
    show(c, catalog, "ods.trade_orders", "id", null, 0);
    System.out.println("\n本步产生的审计记录：");
    show(c, catalog, "ops.ddl_audit", "kafka_offset", "source_table,event,action,alert,detail", from);
  }

  private static void show(Config c, Catalog catalog, String name, String sort, String columns, long fromOffset) throws Exception {
    String[] n = name.split("\\.");
    TableIdentifier id = TableIdentifier.of(c.db(n[0]), n[1]);
    if (!catalog.tableExists(id)) {
      System.out.println("(" + id + " 还不存在)");
      return;
    }
    Table t = catalog.loadTable(id);
    List<Types.NestedField> cols = new ArrayList<>(t.schema().columns());
    if (columns != null) {
      List<String> want = List.of(columns.split(","));
      cols.removeIf(f -> !want.contains(f.name()));
      cols.sort(Comparator.comparingInt(f -> want.indexOf(f.name())));
    }
    List<Record> rows = read(t, sort);
    if (fromOffset > 0) {
      rows.removeIf(r -> (Long) r.getField("kafka_offset") < fromOffset);
    }
    List<String[]> lines = new ArrayList<>();
    lines.add(cols.stream().map(Types.NestedField::name).toArray(String[]::new));
    lines.add(cols.stream().map(f -> f.type().toString()).toArray(String[]::new));
    rows.forEach(r -> lines.add(cols.stream().map(f -> String.valueOf(r.getField(f.name()))).toArray(String[]::new)));
    print(lines);
    System.out.println(rows.size() + " 行");
  }

  @SuppressWarnings({"unchecked", "rawtypes"})
  static List<Record> read(Table t, String sort) throws Exception {
    List<Record> rows = new ArrayList<>();
    try (CloseableIterable<Record> it = IcebergGenerics.read(t).build()) {
      it.forEach(rows::add);
    }
    if (sort != null) {
      rows.sort(Comparator.comparing(r -> (Comparable) r.getField(sort)));
    }
    return rows;
  }

  private static void print(List<String[]> lines) {
    int n = lines.get(0).length;
    int[] w = new int[n];
    lines.forEach(l -> {
      for (int i = 0; i < n; i++) {
        w[i] = Math.max(w[i], width(l[i]));
      }
    });
    for (int k = 0; k < lines.size(); k++) {
      StringBuilder b = new StringBuilder("  ");
      for (int i = 0; i < n; i++) {
        b.append(lines.get(k)[i]).append(" ".repeat(w[i] - width(lines.get(k)[i]) + 2));
      }
      System.out.println(b);
      if (k == 1) {
        int total = 0;
        for (int x : w) {
          total += x + 2;
        }
        System.out.println("  " + "-".repeat(total));
      }
    }
  }

  private static int width(String s) {
    return s.codePoints().map(cp -> cp >= 0x2E80 ? 2 : 1).sum();
  }
}
