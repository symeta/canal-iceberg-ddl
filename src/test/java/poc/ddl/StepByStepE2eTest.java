package poc.ddl;

import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** 一步一步发，每步等全部落表。 */
class StepByStepE2eTest {
  @Test
  void run(@TempDir Path dir) throws Exception {
    try (Stack s = new Stack(dir)) {
      for (Path p : Msg.scenarios()) {
        s.send(Files.readAllLines(p));
        s.await();
      }
      Expected.check(s);
    }
  }
}
