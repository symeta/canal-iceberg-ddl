package poc.ddl;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** 所有消息一次涌入；另外持续更新同一批主键的同时加列，检查不丢新列的值、不重复。 */
class BurstE2eTest {
  @Test
  void run(@TempDir Path dir) throws Exception {
    try (Stack s = new Stack(dir)) {
      s.send(Msg.all());
      List<String> m = new ArrayList<>();
      for (int i = 0; i < 50; i++) {
        m.add(Msg.dml("users", "INSERT", "id:bigint(20)=" + (100 + i), "name:varchar(64)=u"));
      }
      s.send(m);
      s.await();
      assertEquals(52, s.rows("ods.trade_users", "id").size());
      Expected.checkOrders(s);

      // orders 已被暂停，换一张表：把订单的 SQL 模板指向 trade.hot
      s.stopSql();
      Path sql = Files.createDirectory(dir.resolve("sql"));
      try (var files = Files.list(Path.of("sql"))) {
        for (Path f : files.collect(Collectors.toList())) {
          Files.copy(f, sql.resolve(f.getFileName()));
        }
      }
      Files.writeString(sql.resolve("22_hot.sql"), Files.readString(Path.of("sql/20_ods_orders.sql"))
          .replace("trade_orders", "trade_hot").replace("^orders$", "^hot$"));
      s.c.props.setProperty("sql.dir", sql.toString());
      s.c.props.setProperty("sql.jobs", s.c.need("sql.jobs") + " 22_hot.sql");
      s.startSql();
      for (int round = 0; round < 40; round++) {
        List<String> b = new ArrayList<>();
        for (int id = 0; id < 10; id++) {
          b.add(round < 20
              ? Msg.dmlFull("hot", "UPDATE", Map.of("v", "" + (round - 1)), "id", "id:bigint=" + id, "v:int=" + round)
              : Msg.dmlFull("hot", "UPDATE", Map.of("v", "" + (round - 1)), "id", "id:bigint=" + id, "v:int=" + round, "extra:int=" + round));
        }
        s.send(b);
        Thread.sleep(50);
      }
      s.await();
      List<String> rows = s.rows("ods.trade_hot", "v", "extra");
      assertEquals(10, rows.size());
      assertTrue(rows.stream().allMatch("39|39"::equals), rows.toString());
    }
  }
}
