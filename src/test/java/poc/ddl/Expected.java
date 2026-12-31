package poc.ddl;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;

/** 跑完全部演示场景后应有的结果。 */
final class Expected {
  static final List<String> ORDERS = List.of(
      "1|100|PAID|null|null|null", "3|300|NEW|null|null|null", "4|400|NEW|XMAS|null|null",
      "5|5000000000|NEW|null|null|null", "6|600|null|null|null|null", "7|700|null|null|NEWYEAR|null",
      "8|null|null|null|null|88.50 USD");
  static final List<String> AUDIT = List.of(
      "ADD_COLUMN|APPLIED", "ADD_COLUMN|APPLIED", "ALTER_TABLE|LOGGED", "ALTER_TABLE|LOGGED", "ALTER_TABLE|LOGGED",
      "ALTER_TABLE|LOGGED", "ALTER_TABLE|LOGGED", "CREATE_TABLE|LOGGED", "DROP_COLUMN|KEPT", "DROP_COLUMN|KEPT",
      "DROP_PARTITION|IGNORED", "DROP_TABLE|IGNORED", "INCOMPATIBLE_TYPE|VERSIONED", "RECREATE_TABLE|PAUSED",
      "TRUNCATE_TABLE|IGNORED", "WIDEN_TYPE|APPLIED");

  private Expected() {}

  static void check(Stack s) throws Exception {
    assertEquals(List.of("1|alice", "2|bob"), s.rows("ods.trade_users", "id", "name"));
    List<String> offsets = s.rows("raw.canal_events", "kafka_offset");
    assertEquals(Msg.all().size(), offsets.size());
    assertEquals(offsets.size(), offsets.stream().distinct().count());
    checkOrders(s);
  }

  static void checkOrders(Stack s) throws Exception {
    assertEquals(ORDERS, s.rows("ods.trade_orders", "id", "amount", "status", "coupon", "coupon_code", "amount_v2"));
    assertEquals(AUDIT, s.rows("ops.ddl_audit", "event", "action"));
  }
}
