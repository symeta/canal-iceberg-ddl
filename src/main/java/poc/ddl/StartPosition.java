package poc.ddl;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;
import java.util.stream.Collectors;
import org.apache.iceberg.Table;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.OffsetAndTimestamp;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;

/**
 * 决定 upsert 类 SQL 作业从哪里开始读。
 *
 * <p>消费组名带上表结构版本，所以“新结构的消费组还没有位点”就说明 SQL 是第一次按新结构运行，需要回退到结构变更之前，
 * 把旧 SQL 漏掉新列的那些数据重读一遍。目标表按主键覆盖，重读不会产生重复。
 */
final class StartPosition {
  private StartPosition() {}

  static String group(String table, int schemaId) {
    return "sql-" + table + "-s" + schemaId;
  }

  /** 返回要填进 Kafka 建表语句的几行参数。 */
  static String options(Config c, String topic, String name, Table table) throws Exception {
    int current = table.schema().schemaId();
    String group = "'properties.group.id' = '" + group(name, current) + "'";
    Map<TopicPartition, OffsetAndMetadata> committed = Map.of();
    int found = current;
    try (AdminClient admin = AdminClient.create(c.kafka())) {
      for (; found >= 0; found--) {
        committed = committed(admin, group(name, found), topic);
        if (!committed.isEmpty()) {
          break;
        }
      }
    }
    if (committed.isEmpty()) {
      return group + ",\n  'scan.startup.mode' = 'earliest-offset'";
    }
    // found 之后第一次结构变更的时间；结构没变则不限制
    long changedAt = new TreeMap<>(TableDdl.changeTimes(table)).tailMap(found, false).values().stream()
        .min(Long::compare).orElse(Long.MAX_VALUE);
    long margin = Long.parseLong(c.props.getProperty("sql.rewind.seconds", "300")) * 1000;

    List<String> starts = new ArrayList<>();
    Properties p = c.kafka();
    try (KafkaConsumer<byte[], byte[]> consumer =
        new KafkaConsumer<>(p, new ByteArrayDeserializer(), new ByteArrayDeserializer())) {
      List<TopicPartition> parts = consumer.partitionsFor(topic).stream()
          .map(i -> new TopicPartition(topic, i.partition())).collect(Collectors.toList());
      Map<TopicPartition, Long> begin = consumer.beginningOffsets(parts);
      for (TopicPartition tp : parts) {
        long done = committed.containsKey(tp) ? Math.max(committed.get(tp).offset(), begin.get(tp)) : begin.get(tp);
        long from = Math.min(changedAt, timeAt(consumer, tp, done)) - margin;
        OffsetAndTimestamp o = consumer.offsetsForTimes(Map.of(tp, from)).get(tp);
        starts.add("partition:" + tp.partition() + ",offset:" + (o == null ? done : Math.min(o.offset(), done)));
      }
    }
    return group + ",\n  'scan.startup.mode' = 'specific-offsets',\n  'scan.startup.specific-offsets' = '"
        + String.join(";", starts) + "'";
  }

  static Map<TopicPartition, OffsetAndMetadata> committed(AdminClient admin, String group, String topic) throws Exception {
    return admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get().entrySet().stream()
        .filter(e -> e.getKey().topic().equals(topic) && e.getValue() != null)
        .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
  }

  private static long timeAt(KafkaConsumer<byte[], byte[]> consumer, TopicPartition tp, long offset) {
    if (offset < consumer.endOffsets(List.of(tp)).get(tp)) {
      consumer.assign(List.of(tp));
      consumer.seek(tp, offset);
      for (int i = 0; i < 10; i++) {
        for (ConsumerRecord<byte[], byte[]> r : consumer.poll(Duration.ofSeconds(1))) {
          return r.timestamp();
        }
      }
      throw new IllegalStateException("读不到 " + tp + " offset " + offset);
    }
    return System.currentTimeMillis();
  }
}
