package poc.ddl;

import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.common.TopicPartition;

/** 演示和测试用：判断已发送的消息是否全部处理完并落表。 */
final class Progress {
  private Progress() {}

  static void await(Config c, long seconds) throws Exception {
    long deadline = System.currentTimeMillis() + seconds * 1000;
    Catalog catalog = c.catalog().loadCatalog();
    try (AdminClient admin = AdminClient.create(c.kafka())) {
      while (!done(c, admin, catalog)) {
        if (System.currentTimeMillis() > deadline) {
          throw new IllegalStateException("等待超时");
        }
        Thread.sleep(300);
      }
    }
    Thread.sleep(1000); // 位点提交和 Iceberg 提交几乎同时发生，留一点余量
  }

  private static boolean done(Config c, AdminClient admin, Catalog catalog) throws Exception {
    // 按数据流顺序检查：上一级处理完，下一级的终点才确定
    if (!reached(admin, PolicyJob.GROUP, c.need("topic.raw")) || !reached(admin, "sql-raw", c.need("topic.raw"))) {
      return false;
    }
    for (TableIdentifier id : catalog.listTables(org.apache.iceberg.catalog.Namespace.of(c.db("ods")))) {
      Table t = catalog.loadTable(id);
      if (!reached(admin, StartPosition.group(id.name(), t.schema().schemaId()), c.need("topic.clean"))) {
        return false;
      }
    }
    Table audit = catalog.loadTable(TableIdentifier.of(c.db("ops"), SystemTables.AUDIT));
    return reached(admin, StartPosition.group("audit", audit.schema().schemaId()), c.need("topic.audit"));
  }

  static boolean reached(AdminClient admin, String group, String topic) throws Exception {
    List<TopicPartition> parts = admin.describeTopics(List.of(topic)).allTopicNames().get().get(topic).partitions().stream()
        .map(p -> new TopicPartition(topic, p.partition())).collect(Collectors.toList());
    var ends = admin.listOffsets(parts.stream().collect(Collectors.toMap(p -> p, p -> OffsetSpec.latest()))).all().get();
    Map<TopicPartition, ?> committed = StartPosition.committed(admin, group, topic);
    return parts.stream().allMatch(p -> ends.get(p).offset() == 0
        || (committed.containsKey(p)
            && ((org.apache.kafka.clients.consumer.OffsetAndMetadata) committed.get(p)).offset() >= ends.get(p).offset()));
  }
}
