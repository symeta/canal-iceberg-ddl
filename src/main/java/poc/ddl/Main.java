package poc.ddl;

import org.apache.iceberg.catalog.Catalog;

/**
 * 入口，第一个参数选择角色，第二个参数是配置文件：
 *
 * <ul>
 *   <li>policy：Java 策略作业
 *   <li>sql：Flink SQL 作业，第三个参数是 SQL 文件名，一个文件一个作业
 *   <li>watch：表结构变化后重启对应的 SQL 作业（普通进程，不是 Flink 作业）
 * </ul>
 *
 * <p>配置里 runtime=local 时全部在本机进程内运行，sql 会启动所有 SQL 作业并自带 watch 的功能。
 */
public final class Main {
  private Main() {}

  public static void main(String[] args) throws Exception {
    Config c = Config.file(args[1]);
    switch (args[0]) {
      case "policy":
        PolicyJob.build(c).execute("ddl-policy");
        break;
      case "sql":
        if (c.local) {
          new SqlSupervisor(c).run();
        } else {
          SqlJob job = new SqlJob(c, args[2]);
          Catalog catalog = c.catalog().loadCatalog();
          job.awaitTables(catalog);
          job.start(catalog);
        }
        break;
      case "watch":
        new SchemaWatcher(c).run();
        break;
      default:
        throw new IllegalArgumentException("第一个参数只能是 policy、sql 或 watch");
    }
  }
}
