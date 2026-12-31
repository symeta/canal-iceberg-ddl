package poc.ddl;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Files;
import java.nio.file.Path;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;

class PolicyAndTypeTest {
  @Test
  void shippedPolicyFileParses() throws Exception {
    DdlPolicy p = DdlPolicy.parse(Files.readString(Path.of("conf/ddl-policy.yaml")));
    assertEquals("ignore_and_alert", p.action("trade.orders", "drop_table"));
    assertEquals("apply", p.action("trade.orders", "add_column"));
    assertEquals("ignore_and_alert", p.action("trade.audit_log", "add_column"));
    assertEquals("apply", p.action("trade.audit_log", "widen_type"));
  }

  @Test
  void wrongPolicyFailsLoudly() {
    assertThrows(IllegalArgumentException.class, () -> DdlPolicy.parse("default: {drop_table: apply}"));
    assertThrows(IllegalArgumentException.class, () -> DdlPolicy.parse("default: {drop_tabel: ignore}"));
    assertThrows(IllegalArgumentException.class, () -> DdlPolicy.parse(""));
  }

  @Test
  void mysqlTypes() {
    assertEquals(Types.IntegerType.get(), TypeMapper.fromMysql("int(11)"));
    assertEquals(Types.LongType.get(), TypeMapper.fromMysql("int(10) unsigned"));
    assertEquals(Types.DecimalType.of(20, 0), TypeMapper.fromMysql("bigint(20) unsigned"));
    assertEquals(Types.DecimalType.of(12, 2), TypeMapper.fromMysql("decimal(12,2)"));
    assertEquals(Types.StringType.get(), TypeMapper.fromMysql("decimal(65,2)"));
    assertEquals(Types.StringType.get(), TypeMapper.fromMysql("enum('a','b')"));
    assertEquals(Types.TimestampType.withoutZone(), TypeMapper.fromMysql("datetime(6)"));
    assertThrows(IllegalArgumentException.class, () -> TypeMapper.fromMysql("geometry"));
    assertTrue(TypeMapper.fits(Types.DecimalType.of(10, 2), Types.DecimalType.of(12, 2)));
    assertFalse(TypeMapper.fits(Types.DecimalType.of(10, 2), Types.DecimalType.of(12, 4)));
    assertNull(TypeMapper.toJson(Types.TimestampType.withoutZone(), "0000-00-00 00:00:00"));
  }
}
