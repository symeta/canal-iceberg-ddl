package poc.ddl;

import static org.junit.jupiter.api.Assertions.*;
import static poc.ddl.Msg.ddl;
import static poc.ddl.Msg.dml;
import static poc.ddl.Msg.dmlFull;

import com.fasterxml.jackson.databind.JsonNode;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.apache.iceberg.Schema;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.flink.CatalogLoader;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** 策略算子本身：输入 Canal 消息，检查改表结果、干净消息和审计。 */
class PolicyFunctionTest {
  @TempDir Path dir;
  CatalogLoader catalog;
  KeyedOneInputStreamOperatorTestHarness<String, RawEvent, String> h;
  int offset;

  @BeforeEach
  void setUp() throws Exception {
    catalog = CatalogLoader.hadoop("t", new org.apache.hadoop.conf.Configuration(), Map.of("warehouse", dir.toUri().toString()));
    open("default: {}", null);
  }

  @AfterEach
  void close() throws Exception {
    h.close();
  }

  void open(String yaml, OperatorSubtaskState state) throws Exception {
    h = new KeyedOneInputStreamOperatorTestHarness<>(
        new KeyedProcessOperator<>(new DdlPolicyFunction(DdlPolicy.parse(yaml), catalog, "ods")), e -> e.tableKey, Types.STRING);
    h.setup();
    if (state != null) {
      h.initializeState(state);
    }
    h.open();
  }

  void send(String... messages) throws Exception {
    for (String m : messages) {
      h.processElement(new StreamRecord<>(new ParseFunction().map(new RawEvent("raw", 0, offset++, 1L, m))));
    }
  }

  List<String> clean() throws Exception {
    List<String> r = new ArrayList<>();
    for (String s : h.extractOutputValues()) {
      JsonNode n = Msg.JSON.readTree(s);
      r.add(n.get("type").asText() + n.get("data").get(0) + (n.get("old").isNull() ? "" : " old" + n.get("old").get(0)));
    }
    return r;
  }

  List<String> audit() {
    List<String> r = new ArrayList<>();
    var q = h.getSideOutput(DdlPolicyFunction.AUDIT);
    if (q != null) {
      q.forEach(a -> r.add(a.getValue().event + "|" + a.getValue().action));
    }
    return r;
  }

  Schema schema(String table) {
    return catalog.loadCatalog().loadTable(TableIdentifier.of("ods", "trade_" + table)).schema();
  }

  @Test
  void updateKeepsOldValuesForDownstreamSql() throws Exception {
    send(dml("t", "INSERT", "id:bigint=1", "a:int=1"), dmlFull("t", "UPDATE", Map.of("a", "1"), "id", "id:bigint=1", "a:int=2"),
        dml("t", "DELETE", "id:bigint=1", "a:int=2"));
    assertEquals(List.of("INSERT{\"id\":\"1\",\"a\":\"1\"}", "UPDATE{\"id\":\"1\",\"a\":\"2\"} old{\"a\":\"1\"}",
        "DELETE{\"id\":\"1\",\"a\":\"2\"}"), clean());
  }

  @Test
  void primaryKeyUpdateBecomesDeleteAndInsert() throws Exception {
    send(dml("t", "INSERT", "id:bigint=1", "a:int=1"), dmlFull("t", "UPDATE", Map.of("id", "1"), "id", "id:bigint=9", "a:int=1"));
    assertEquals(List.of("DELETE{\"id\":\"1\",\"a\":\"1\"}", "INSERT{\"id\":\"9\",\"a\":\"1\"}"), clean().subList(1, 3));
  }

  @Test
  void dropTableKeepsTableAndSendsNothing() throws Exception {
    send(dml("t", "INSERT", "id:bigint=1", "a:int=1"), ddl("t", "ERASE", "DROP TABLE t"));
    assertEquals(1, clean().size());
    assertEquals(List.of("DROP_TABLE|IGNORED"), audit());
    assertNotNull(schema("t"));
  }

  @Test
  void dropStateSurvivesRestartAndRecreatePauses() throws Exception {
    send(dml("t", "INSERT", "id:bigint=1", "a:int=1"), ddl("t", "ERASE", "DROP TABLE t"));
    OperatorSubtaskState s = h.snapshot(1, 1);
    h.close();
    open("default: {}", s);
    send(ddl("t", "CREATE", "CREATE TABLE t"), dml("t", "INSERT", "id:bigint=1", "x:int=7"));
    assertEquals(List.of(), clean());
    assertEquals(List.of("RECREATE_TABLE|PAUSED"), audit());

    s = h.snapshot(2, 2);
    h.close();
    open("tables: {trade.t: {resume_token: ok}}", s);
    send(dml("t", "INSERT", "id:bigint=2", "x:int=7"));
    assertEquals(1, clean().size());
    assertEquals("RESUME|RESUMED", audit().get(0));
  }

  /** 作业在改表后、checkpoint 前崩溃：重放同一条消息，不能重复加列。 */
  @Test
  void replayAfterCrashIsIdempotent() throws Exception {
    send(dml("t", "INSERT", "id:bigint=1", "a:int=1"));
    OperatorSubtaskState s = h.snapshot(1, 1);
    String change = dml("t", "INSERT", "id:bigint=2", "a:varchar(9)=x", "b:int=3");
    send(change);
    String after = schema("t").toString();
    h.close();
    open("default: {}", s);
    send(change);
    assertEquals(after, schema("t").toString());
    assertEquals(List.of("INSERT{\"id\":\"2\",\"a\":null,\"a_v2\":\"x\",\"b\":\"3\"}"), clean());
  }

  @Test
  void badMessagesAreSkippedAndAudited() throws Exception {
    send("not json", dml("t", "INSERT", "id:bigint=1", "a:int=abc"), dml("t", "INSERT", "id:bigint=2", "a:int=2"));
    assertEquals(List.of("INSERT{\"id\":\"2\",\"a\":\"2\"}"), clean());
    assertEquals(List.of("PARSE_ERROR|SKIPPED", "ROW_ERROR|SKIPPED"), audit());
  }

  @Test
  void primaryKeyChangePausesOnlyThatTable() throws Exception {
    send(dml("t", "INSERT", "id:bigint=1", "a:int=1"), dmlFull("t", "INSERT", null, "a", "id:bigint=2", "a:int=2"),
        dml("t", "INSERT", "id:bigint=3", "a:int=3"), dml("u", "INSERT", "id:bigint=1", "a:int=1"));
    assertEquals(2, clean().size());
    assertEquals(List.of("PRIMARY_KEY|PAUSED"), audit());
  }

  @Test
  void addColumnCanBeTurnedOffPerTable() throws Exception {
    h.close();
    open("tables: {trade.t: {add_column: ignore_and_alert}}", null);
    send(dml("t", "INSERT", "id:bigint=1", "a:int=1"), dml("t", "INSERT", "id:bigint=2", "a:int=1", "b:int=3"),
        dml("u", "INSERT", "id:bigint=1"), dml("u", "INSERT", "id:bigint=2", "b:int=3"));
    assertNull(schema("t").findField("b"));
    assertNotNull(schema("u").findField("b"));
    assertEquals(List.of("ADD_COLUMN|IGNORED", "ADD_COLUMN|APPLIED"), audit());
  }

  @Test
  void coldStartUsesExistingTable() throws Exception {
    send(dml("t", "INSERT", "id:bigint=1", "a:int=1"));
    h.close();
    open("default: {}", null); // 没有 state
    send(dml("t", "INSERT", "id:bigint=2", "a:bigint=5000000000"));
    assertEquals("long", schema("t").findType("a").toString());
    assertEquals(List.of("WIDEN_TYPE|APPLIED"), audit());
  }
}
