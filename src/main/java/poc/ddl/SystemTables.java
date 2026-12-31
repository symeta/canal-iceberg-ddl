package poc.ddl;

import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.types.Types;

/** 两张结构固定的表：raw.canal_events 和 ops.ddl_audit。 */
public final class SystemTables {
  public static final String RAW = "canal_events";
  public static final String AUDIT = "ddl_audit";

  static final Schema RAW_SCHEMA = new Schema(
      Types.NestedField.optional(1, "ingest_time", Types.TimestampType.withZone()),
      Types.NestedField.optional(2, "event_time", Types.TimestampType.withZone()),
      Types.NestedField.optional(3, "source_table", Types.StringType.get()),
      Types.NestedField.optional(4, "type", Types.StringType.get()),
      Types.NestedField.optional(5, "is_ddl", Types.BooleanType.get()),
      Types.NestedField.optional(6, "payload", Types.StringType.get()),
      Types.NestedField.optional(7, "kafka_topic", Types.StringType.get()),
      Types.NestedField.optional(8, "kafka_partition", Types.IntegerType.get()),
      Types.NestedField.optional(9, "kafka_offset", Types.LongType.get()));

  static final Schema AUDIT_SCHEMA = new Schema(
      List.of(
          Types.NestedField.required(1, "audit_id", Types.StringType.get()),
          Types.NestedField.optional(2, "event_time", Types.TimestampType.withZone()),
          Types.NestedField.optional(3, "source_table", Types.StringType.get()),
          Types.NestedField.optional(4, "event", Types.StringType.get()),
          Types.NestedField.optional(5, "action", Types.StringType.get()),
          Types.NestedField.optional(6, "alert", Types.BooleanType.get()),
          Types.NestedField.optional(7, "detail", Types.StringType.get()),
          Types.NestedField.optional(8, "ddl_sql", Types.StringType.get()),
          Types.NestedField.optional(9, "kafka_topic", Types.StringType.get()),
          Types.NestedField.optional(10, "kafka_partition", Types.IntegerType.get()),
          Types.NestedField.optional(11, "kafka_offset", Types.LongType.get())),
      Set.of(1));

  private SystemTables() {}

  static void ensure(Catalog catalog, String rawDb, String odsDb, String opsDb) {
    for (String db : new String[] {rawDb, odsDb, opsDb}) {
      Namespace ns = Namespace.of(db);
      if (!((SupportsNamespaces) catalog).namespaceExists(ns)) {
        ((SupportsNamespaces) catalog).createNamespace(ns);
      }
    }
    create(catalog, TableIdentifier.of(rawDb, RAW), RAW_SCHEMA,
        PartitionSpec.builderFor(RAW_SCHEMA).day("ingest_time").build(), false);
    create(catalog, TableIdentifier.of(opsDb, AUDIT), AUDIT_SCHEMA, PartitionSpec.unpartitioned(), true);
  }

  private static void create(Catalog catalog, TableIdentifier id, Schema schema, PartitionSpec spec, boolean upsert) {
    if (!catalog.tableExists(id)) {
      catalog.createTable(id, schema, spec,
          Map.of("format-version", "2", "write.upsert.enabled", String.valueOf(upsert)));
    }
  }
}
