package poc.ddl;

import java.io.FileInputStream;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import java.util.stream.Stream;
import org.apache.flink.configuration.Configuration;
import org.apache.iceberg.aws.s3.S3FileIO;
import org.apache.iceberg.flink.CatalogLoader;

/** 作业配置，来自命令行指定的 properties 文件。 */
final class Config {
  final Properties props;
  final boolean local;

  Config(Properties props, boolean local) {
    this.props = props;
    this.local = local;
  }

  static Config file(String path) throws Exception {
    Properties p = new Properties();
    try (InputStream in = new FileInputStream(path)) {
      p.load(in);
    }
    return new Config(p, "local".equals(p.getProperty("runtime")));
  }

  String need(String k) {
    String v = props.getProperty(k);
    if (v == null || v.isEmpty()) {
      throw new IllegalArgumentException("缺少配置 " + k);
    }
    return v;
  }

  /** 库名：raw、ods、ops，可用 db.raw 等覆盖。 */
  String db(String name) {
    return props.getProperty("db." + name, name);
  }

  /** Kafka 客户端参数，数据源、写出和位点查询共用。 */
  Properties kafka() {
    Properties p = new Properties();
    p.setProperty("bootstrap.servers", need("kafka.bootstrap"));
    // 认证等参数：kafka.client.xxx 原样传给 Kafka 客户端
    props.stringPropertyNames().stream().filter(k -> k.startsWith("kafka.client."))
        .forEach(k -> p.setProperty(k.substring("kafka.client.".length()), props.getProperty(k)));
    return p;
  }

  CatalogLoader catalog() {
    String warehouse = need("warehouse");
    if ("glue".equals(props.getProperty("catalog"))) {
      Map<String, String> p = new HashMap<>();
      p.put("warehouse", warehouse);
      p.put("io-impl", "org.apache.iceberg.aws.s3.S3FileIO");
      return CatalogLoader.custom("lake", p, new org.apache.hadoop.conf.Configuration(false),
          "org.apache.iceberg.aws.glue.GlueCatalog");
    }
    return CatalogLoader.hadoop("lake", new org.apache.hadoop.conf.Configuration(), Map.of("warehouse", warehouse));
  }

  /** 本地作业的 Flink 参数；restore 为 true 时从最近的 checkpoint 恢复。集群上由 FlinkDeployment 的 flinkConfiguration 决定。 */
  Configuration flink(String job, boolean restore) throws Exception {
    Configuration conf = new Configuration();
    if (!local) {
      return conf;
    }
    Path dir = Path.of(need("checkpoint.dir"), job);
    conf.setString("execution.checkpointing.interval", props.getProperty("checkpoint.interval", "5s"));
    conf.setString("execution.checkpointing.dir", dir.toUri().toString());
    conf.setString("execution.checkpointing.externalized-checkpoint-retention", "RETAIN_ON_CANCELLATION");
    if (restore && Files.isDirectory(dir)) {
      try (Stream<Path> s = Files.walk(dir, 3)) {
        Path latest = s.filter(p -> p.getFileName().toString().equals("_metadata"))
            .max((a, b) -> Long.compare(a.toFile().lastModified(), b.toFile().lastModified())).orElse(null);
        if (latest != null) {
          conf.setString("execution.state-recovery.path", latest.getParent().toUri().toString());
        }
      }
    }
    return conf;
  }

  static String readText(String path) throws Exception {
    if (!path.startsWith("s3://")) {
      return Files.readString(Path.of(path));
    }
    try (S3FileIO io = new S3FileIO()) {
      io.initialize(Map.of());
      try (InputStream in = io.newInputFile(path).newStream()) {
        return new String(in.readAllBytes(), StandardCharsets.UTF_8);
      }
    }
  }
}
