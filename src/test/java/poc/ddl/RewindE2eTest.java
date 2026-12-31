package poc.ddl;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Path;
import java.util.List;
import org.apache.flink.core.execution.JobClient;
import org.apache.kafka.clients.admin.AdminClient;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** 旧字段的 SQL 已经处理过带新列的数据（新列的值当时被漏掉），换成新字段后必须补回来。 */
class RewindE2eTest {
  @Test
  void run(@TempDir Path dir) throws Exception {
    List<String> all = Msg.all();
    try (Stack s = new Stack(dir)) {
      s.send(all.subList(0, 5));
      s.await();
      s.stopSql();
      JobClient old = new SqlJob(s.c, "20_ods_orders.sql").start(s.c.catalog().loadCatalog()); // 没有自动重启
      s.send(all.subList(5, 7)); // 加列 coupon，并插入订单 4（coupon=XMAS）
      try (AdminClient a = AdminClient.create(s.c.kafka())) {
        long deadline = System.currentTimeMillis() + 30_000;
        while (!(s.rows("ods.trade_orders", "id").contains("4")
            && Progress.reached(a, StartPosition.group("trade_orders", 0), s.c.need("topic.clean")))) {
          assertTrue(System.currentTimeMillis() < deadline, "旧 SQL 没有处理到订单 4");
          Thread.sleep(200);
        }
      }
      assertTrue(s.rows("ods.trade_orders", "id", "coupon").contains("4|null"), "前提：旧 SQL 漏掉了新列");
      old.cancel().get();
      Thread.sleep(3000); // 让结构变更时间早于回退余量（1 秒），确保靠的是变更时间而不是余量
      s.startSql();
      s.await();
      assertEquals(List.of("1|null", "3|null", "4|XMAS"), s.rows("ods.trade_orders", "id", "coupon"));
    }
  }
}
