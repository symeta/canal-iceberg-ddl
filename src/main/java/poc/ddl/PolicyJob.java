package poc.ddl;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import java.nio.charset.StandardCharsets;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;

/** 作业 1（Java + YAML）：原始 topic → DDL 策略 → 干净 topic 和审计 topic。对 Iceberg 只改表结构，不写数据。 */
final class PolicyJob {
  static final String GROUP = "ddl-policy";

  private PolicyJob() {}

  static StreamExecutionEnvironment build(Config c) throws Exception {
    SystemTables.ensure(c.catalog().loadCatalog(), c.db("raw"), c.db("ods"), c.db("ops"));
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(c.flink("policy", true));
    if (c.local) {
      env.setParallelism(1);
    }
    KafkaSource<RawEvent> source = KafkaSource.<RawEvent>builder()
        .setProperties(c.kafka())
        .setTopics(c.need("topic.raw"))
        .setGroupId(GROUP)
        .setStartingOffsets(OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST))
        .setDeserializer(new RawDeserializer())
        .build();
    DataStream<RawEvent> events = env.fromSource(source, WatermarkStrategy.noWatermarks(), "raw-topic").uid("raw-topic");

    // 解析的并行度必须和数据源一致，否则 Flink 会轮询分发，同一张表的 DDL 和数据就乱序了
    SingleOutputStreamOperator<String> clean = events
        .map(new ParseFunction()).setParallelism(events.getParallelism()).uid("parse").name("parse")
        .keyBy(e -> e.tableKey)
        .process(new DdlPolicyFunction(DdlPolicy.parse(Config.readText(c.need("policy.path"))), c.catalog(), c.db("ods")))
        .uid("ddl-policy").name("ddl-policy").returns(Types.STRING);
    clean.sinkTo(sink(c, "topic.clean")).uid("clean-topic").name("clean-topic");
    clean.getSideOutput(DdlPolicyFunction.AUDIT).map(PolicyJob::auditJson).returns(Types.STRING).uid("audit-json")
        .sinkTo(sink(c, "topic.audit")).uid("audit-topic").name("audit-topic");
    return env;
  }

  /** 至少一次：重启时可能重发，下游按主键覆盖，所以结果不重复。 */
  private static KafkaSink<String> sink(Config c, String topic) {
    return KafkaSink.<String>builder()
        .setKafkaProducerConfig(c.kafka())
        .setBootstrapServers(c.need("kafka.bootstrap"))
        .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
        .setRecordSerializer(KafkaRecordSerializationSchema.<String>builder()
            .setTopic(c.need(topic)).setValueSerializationSchema(new SimpleStringSchema())
            .setPartitioner(new FirstPartition()).build())
        .build();
  }

  /** 干净 topic 固定写一个分区，保证顺序。 */
  static class FirstPartition extends org.apache.flink.streaming.connectors.kafka.partitioner.FlinkKafkaPartitioner<String> {
    @Override
    public int partition(String record, byte[] key, byte[] value, String topic, int[] partitions) {
      return partitions[0];
    }
  }

  private static String auditJson(AuditEvent a) throws Exception {
    return new ObjectMapper().setPropertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE).writeValueAsString(a);
  }

  static class RawDeserializer implements KafkaRecordDeserializationSchema<RawEvent> {
    @Override
    public void deserialize(ConsumerRecord<byte[], byte[]> r, Collector<RawEvent> out) {
      if (r.value() != null) {
        out.collect(new RawEvent(r.topic(), r.partition(), r.offset(), System.currentTimeMillis(),
            new String(r.value(), StandardCharsets.UTF_8)));
      }
    }

    @Override
    public TypeInformation<RawEvent> getProducedType() {
      return TypeInformation.of(RawEvent.class);
    }
  }
}
