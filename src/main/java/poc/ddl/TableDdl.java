package poc.ddl;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.Transaction;
import org.apache.iceberg.UpdateSchema;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;

/** 对数仓表执行结构变更：只会建表、加列、放宽类型，没有删除操作。可重复执行。 */
public final class TableDdl {
  /** 表属性：某个 schema 版本的生效时间。SQL 作业据此决定重读起点。 */
  private static final String CHANGED_AT = "ddl-policy.schema-changed-at.";
  private static final int RETRIES = 10;

  private TableDdl() {}

  static void apply(Catalog catalog, TableIdentifier id, Map<String, String> columns, List<String> pk)
      throws InterruptedException {
    for (int i = 1; ; i++) {
      try {
        if (catalog.tableExists(id)) {
          evolve(catalog.loadTable(id), columns);
        } else {
          create(catalog, id, columns, pk);
        }
        return;
      } catch (CommitFailedException | AlreadyExistsException ex) {
        if (i == RETRIES) { // SQL 作业在同时提交数据时会冲突，重新加载后再试
          throw ex;
        }
        Thread.sleep(200L * i);
      }
    }
  }

  private static void create(Catalog catalog, TableIdentifier id, Map<String, String> columns, List<String> pk) {
    List<Types.NestedField> fields = new ArrayList<>();
    Set<Integer> ids = new HashSet<>();
    columns.forEach((name, type) -> {
      int n = fields.size() + 1;
      boolean isPk = pk.contains(name);
      fields.add(Types.NestedField.of(n, !isPk, name, TypeMapper.parseType(type)));
      if (isPk) {
        ids.add(n);
      }
    });
    Map<String, String> props = new HashMap<>();
    props.put("format-version", "2");
    props.put("write.upsert.enabled", "true");
    props.put(CHANGED_AT + 0, String.valueOf(System.currentTimeMillis()));
    catalog.createTable(id, new Schema(fields, ids), PartitionSpec.unpartitioned(), props);
  }

  private static void evolve(Table table, Map<String, String> columns) {
    long now = System.currentTimeMillis();
    Transaction txn = table.newTransaction();
    UpdateSchema update = txn.updateSchema();
    boolean changed = false;
    for (Map.Entry<String, String> c : columns.entrySet()) {
      Type.PrimitiveType want = TypeMapper.parseType(c.getValue());
      Types.NestedField have = table.schema().findField(c.getKey());
      if (have == null) {
        update.addColumn(c.getKey(), want);
        changed = true;
      } else if (!TypeMapper.fits(want, have.type().asPrimitiveType())) {
        update.updateColumn(c.getKey(), want);
        changed = true;
      }
    }
    if (changed) {
      update.commit();
      txn.updateProperties().set(CHANGED_AT + txn.table().schema().schemaId(), String.valueOf(now)).commit();
      txn.commitTransaction();
    }
  }

  static TreeMap<Integer, Long> changeTimes(Table table) {
    TreeMap<Integer, Long> r = new TreeMap<>();
    table.properties().forEach((k, v) -> {
      if (k.startsWith(CHANGED_AT)) {
        r.put(Integer.parseInt(k.substring(CHANGED_AT.length())), Long.parseLong(v));
      }
    });
    return r;
  }
}
