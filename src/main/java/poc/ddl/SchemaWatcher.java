package poc.ddl;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;
import org.apache.iceberg.catalog.Catalog;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 集群上用：发现 Iceberg 表结构变化后，让 Flink Operator 重启对应的 SQL 作业，作业启动时会按新结构展开字段。
 *
 * <p>做法是修改 FlinkDeployment 的 spec.restartNonce，取值为“表结构版本 × 1000 + 手动重启次数”，
 * 这样手动重启不会和表结构变化冲突。没有设置过时视为 0，即初始结构。
 */
final class SchemaWatcher {
  private static final Logger LOG = LoggerFactory.getLogger(SchemaWatcher.class);
  private static final Path SA = Path.of("/var/run/secrets/kubernetes.io/serviceaccount");

  private final Config c;
  private final Catalog catalog;
  private final Map<String, SqlJob> jobs = new LinkedHashMap<>();
  private final HttpClient http;
  private final String base;

  SchemaWatcher(Config c) throws Exception {
    this.c = c;
    this.catalog = c.catalog().loadCatalog();
    for (String file : c.need("sql.jobs").trim().split("\\s+")) {
      SqlJob job = new SqlJob(c, file);
      if (job.usesTableColumns()) {
        jobs.put(deployment(file), job);
      }
    }
    this.http = HttpClient.newBuilder().sslContext(clusterCa()).connectTimeout(Duration.ofSeconds(10)).build();
    this.base = "https://kubernetes.default.svc/apis/flink.apache.org/v1beta1/namespaces/"
        + Files.readString(SA.resolve("namespace")).trim() + "/flinkdeployments/";
  }

  /** 20_ods_orders.sql → sql-20-ods-orders，要和部署脚本的命名一致。 */
  static String deployment(String file) {
    return "sql-" + file.replace(".sql", "").replace('_', '-');
  }

  void run() throws Exception {
    LOG.info("开始监视：{}", jobs.keySet());
    while (true) {
      for (Map.Entry<String, SqlJob> e : jobs.entrySet()) {
        try {
          check(e.getKey(), e.getValue());
        } catch (Exception ex) {
          LOG.warn("检查 {} 失败，稍后重试：{}", e.getKey(), ex.toString());
        }
      }
      Thread.sleep(Long.parseLong(c.props.getProperty("watch.interval.seconds", "5")) * 1000);
    }
  }

  private void check(String name, SqlJob job) throws Exception {
    long version = job.schemaVersion(catalog);
    if (version < 0) {
      return; // 表还没建，SQL 作业自己会等
    }
    JsonNode d = call(HttpRequest.newBuilder().GET(), name);
    if (d == null || !"running".equals(d.at("/spec/job/state").asText("running"))) {
      return; // 没部署，或被人为停止
    }
    long known = d.at("/spec/restartNonce").asLong(0) / 1000;
    if (known < version) {
      String body = "{\"spec\":{\"restartNonce\":" + version * 1000 + "}}";
      call(HttpRequest.newBuilder().header("Content-Type", "application/merge-patch+json")
          .method("PATCH", HttpRequest.BodyPublishers.ofString(body)), name);
      LOG.info("表结构版本 {} → {}，已通知 Flink Operator 重启 {}", known, version, name);
    }
  }

  private JsonNode call(HttpRequest.Builder request, String name) throws Exception {
    String token = Files.readString(SA.resolve("token")).trim(); // 会定期轮换，每次重新读
    HttpResponse<String> r = http.send(request.uri(URI.create(base + name)).timeout(Duration.ofSeconds(20))
        .header("Authorization", "Bearer " + token).build(), HttpResponse.BodyHandlers.ofString());
    if (r.statusCode() == 404) {
      return null;
    }
    if (r.statusCode() >= 300) {
      throw new IllegalStateException("Kubernetes API 返回 " + r.statusCode() + " " + r.body());
    }
    return new ObjectMapper().readTree(r.body());
  }

  private static SSLContext clusterCa() throws Exception {
    KeyStore ks = KeyStore.getInstance(KeyStore.getDefaultType());
    ks.load(null, null);
    try (InputStream in = Files.newInputStream(SA.resolve("ca.crt"))) {
      int i = 0;
      for (Certificate cert : CertificateFactory.getInstance("X.509").generateCertificates(in)) {
        ks.setCertificateEntry("ca" + i++, cert);
      }
    }
    TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
    tmf.init(ks);
    SSLContext ctx = SSLContext.getInstance("TLS");
    ctx.init(null, tmf.getTrustManagers(), null);
    return ctx;
  }
}
