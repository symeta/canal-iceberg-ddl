package poc.ddl;

import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.flink.core.execution.JobClient;
import org.apache.iceberg.catalog.Catalog;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** 本地用：启动所有 SQL 作业，并在表结构变化后自动用新字段重启对应的那个。 */
final class SqlSupervisor implements Runnable {
  private static final Logger LOG = LoggerFactory.getLogger(SqlSupervisor.class);

  private static final class Running {
    String shape;
    JobClient client;
  }

  private final Catalog catalog;
  private final Map<SqlJob, Running> jobs = new LinkedHashMap<>();
  private volatile boolean stop;

  SqlSupervisor(Config c) throws Exception {
    this.catalog = c.catalog().loadCatalog();
    for (String files : c.need("sql.jobs").trim().split("\\s+")) {
      jobs.put(new SqlJob(c, files), new Running());
    }
  }

  void stop() {
    stop = true;
  }

  @Override
  public void run() {
    while (!stop) {
      for (Map.Entry<SqlJob, Running> e : jobs.entrySet()) {
        try {
          check(e.getKey(), e.getValue());
        } catch (Exception ex) {
          LOG.warn("SQL 作业检查失败，稍后重试", ex);
        }
      }
      sleep(1000);
    }
    jobs.values().forEach(r -> cancel(r.client));
  }

  private void check(SqlJob job, Running r) throws Exception {
    String shape = job.shape(catalog);
    if (shape == null || (shape.equals(r.shape) && alive(r.client))) {
      return;
    }
    if (r.client != null) {
      LOG.info(shape.equals(r.shape) ? "SQL 作业已退出，重启" : "表结构已变化，用新字段重启 SQL 作业");
      cancel(r.client);
      r.client = null;
      LOG.info("旧的 SQL 作业已停止");
    }
    r.client = job.start(catalog);
    r.shape = shape;
  }

  private static boolean alive(JobClient client) {
    try {
      return client != null && !client.getJobStatus().get().isGloballyTerminalState();
    } catch (Exception e) {
      return false; // 本地作业结束后 MiniCluster 会关闭，查询失败即已退出
    }
  }

  private static void cancel(JobClient client) {
    if (!alive(client)) {
      return;
    }
    try {
      client.cancel().get();
    } catch (Exception e) {
      LOG.debug("取消作业", e);
    }
    while (alive(client)) {
      sleep(100);
    }
  }

  private static void sleep(long ms) {
    try {
      Thread.sleep(ms);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }
}
