package poc.ddl;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import java.util.stream.Collectors;
import org.apache.flink.core.execution.JobClient;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.Record;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.testcontainers.kafka.KafkaContainer;

/** 端到端测试环境：Docker Kafka + Java 策略作业 + 全部 Flink SQL 作业。 */
final class Stack implements AutoCloseable {
  final Config c;
  private final KafkaContainer kafka = new KafkaContainer("apache/kafka:3.9.1");
  private final KafkaProducer<String, String> producer;
  private JobClient policy;
  private SqlSupervisor sql;
  private Thread sqlThread;

  Stack(Path dir) throws Exception {
    kafka.start();
    Properties p = new Properties();
    try (var in = Files.newInputStream(Path.of("src/test/resources/local.properties"))) {
      p.load(in);
    }
    p.setProperty("kafka.bootstrap", kafka.getBootstrapServers());
    p.setProperty("warehouse", dir.resolve("warehouse").toUri().toString());
    p.setProperty("checkpoint.dir", dir.resolve("checkpoints").toString());
    p.setProperty("checkpoint.interval", "500ms");
    p.setProperty("sql.rewind.seconds", "1");
    c = new Config(p, true);
    try (AdminClient a = AdminClient.create(c.kafka())) {
      a.createTopics(List.of("topic.raw", "topic.clean", "topic.audit").stream()
          .map(t -> new NewTopic(c.need(t), 1, (short) 1)).collect(Collectors.toList())).all().get();
    }
    producer = new KafkaProducer<>(c.kafka(), new StringSerializer(), new StringSerializer());
    startPolicy();
    startSql();
  }

  void startPolicy() throws Exception {
    policy = PolicyJob.build(c).executeAsync("policy-" + UUID.randomUUID());
  }

  void stopPolicy() throws Exception {
    policy.cancel().get();
    Thread.sleep(500);
  }

  void startSql() throws Exception {
    sql = new SqlSupervisor(c);
    sqlThread = new Thread(sql);
    sqlThread.start();
  }

  void stopSql() throws Exception {
    sql.stop();
    sqlThread.join();
  }

  void send(List<String> messages) throws Exception {
    for (String m : messages) {
      producer.send(new ProducerRecord<>(c.need("topic.raw"), 0, null, m)).get();
    }
  }

  void await() throws Exception {
    Progress.await(c, 60);
  }

  List<String> rows(String id, String... cols) throws Exception {
    List<String> r = new ArrayList<>();
    for (Record rec : Inspect.read(c.catalog().loadCatalog().loadTable(TableIdentifier.parse(id)), null)) {
      List<String> v = new ArrayList<>();
      for (String col : cols) {
        v.add(String.valueOf(rec.getField(col)));
      }
      r.add(String.join("|", v));
    }
    Collections.sort(r);
    return r;
  }

  @Override
  public void close() throws Exception {
    stopSql();
    stopPolicy();
    producer.close();
    kafka.stop();
  }
}
