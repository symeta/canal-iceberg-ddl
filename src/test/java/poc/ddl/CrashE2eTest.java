package poc.ddl;

import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** 处理途中反复停掉策略作业和 SQL 作业（包括 SQL 停机期间发生结构变更），最终结果应与正常运行一致。 */
class CrashE2eTest {
  @Test
  void run(@TempDir Path dir) throws Exception {
    List<String> all = Msg.all();
    try (Stack s = new Stack(dir)) {
      s.send(all.subList(0, 4));
      Thread.sleep(3000);
      s.stopSql();
      s.send(all.subList(4, 9)); // 停机期间：删订单 2、加列、放宽类型
      Thread.sleep(1500);
      s.stopPolicy();
      s.startSql();
      s.send(all.subList(9, 14));
      s.startPolicy();
      Thread.sleep(2500);
      s.stopPolicy();
      s.stopSql();
      s.send(all.subList(14, all.size()));
      s.startSql();
      s.startPolicy();
      s.await();
      Expected.check(s);
    }
  }
}
