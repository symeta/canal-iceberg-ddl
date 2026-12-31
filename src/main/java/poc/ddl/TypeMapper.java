package poc.ddl;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.charset.StandardCharsets;
import java.sql.Timestamp;
import java.time.LocalDate;
import java.util.Base64;
import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.types.Types;

/** MySQL 类型 → Iceberg 类型，以及值的校验和格式转换。 */
public final class TypeMapper {
  private static final Pattern TYPE = Pattern.compile("^([a-z]+)\\s*(?:\\(([^)]*)\\))?(.*)$");

  private TypeMapper() {}

  public static Type.PrimitiveType fromMysql(String mysqlType) {
    Matcher m = TYPE.matcher(mysqlType.trim().toLowerCase(Locale.ROOT));
    if (!m.matches()) {
      throw new IllegalArgumentException("无法识别的 MySQL 类型：" + mysqlType);
    }
    boolean unsigned = m.group(3).contains("unsigned");
    switch (m.group(1)) {
      case "tinyint": case "smallint": case "mediumint": case "year": case "bool": case "boolean":
        return Types.IntegerType.get();
      case "int": case "integer":
        return unsigned ? Types.LongType.get() : Types.IntegerType.get();
      case "bigint":
        return unsigned ? Types.DecimalType.of(20, 0) : Types.LongType.get();
      case "bit":
        return Types.DecimalType.of(20, 0);
      case "float":
        return Types.FloatType.get();
      case "double": case "real":
        return Types.DoubleType.get();
      case "decimal": case "numeric":
        String[] ps = (m.group(2) == null ? "10,0" : m.group(2)).split(",");
        int p = Integer.parseInt(ps[0].trim());
        int s = ps.length > 1 ? Integer.parseInt(ps[1].trim()) : 0;
        // Iceberg 精度上限是 38，MySQL 是 65。超出时存字符串，避免丢精度
        return p > 38 ? Types.StringType.get() : Types.DecimalType.of(p, s);
      case "date":
        return Types.DateType.get();
      case "datetime": case "timestamp":
        return Types.TimestampType.withoutZone();
      case "char": case "varchar": case "tinytext": case "text": case "mediumtext": case "longtext":
      case "enum": case "set": case "json": case "time":
        return Types.StringType.get();
      case "binary": case "varbinary": case "tinyblob": case "blob": case "mediumblob": case "longblob":
        return Types.BinaryType.get();
      default:
        throw new IllegalArgumentException("无法识别的 MySQL 类型：" + mysqlType);
    }
  }

  /** from 的值能否无损放进类型为 to 的列。 */
  public static boolean fits(Type from, Type.PrimitiveType to) {
    return from.equals(to) || TypeUtil.isPromotionAllowed(from, to);
  }

  public static Type.PrimitiveType parseType(String s) {
    return Types.fromPrimitiveString(s);
  }

  /** 校验并转成干净 topic 里的字符串，格式与 Flink SQL 的 canal-json 一致；值不合法时抛异常。 */
  public static String toJson(Type.PrimitiveType type, String v) {
    if (v == null) {
      return null;
    }
    switch (type.typeId()) {
      case INTEGER:
        return String.valueOf(Integer.parseInt(v.trim()));
      case LONG:
        return String.valueOf(Long.parseLong(v.trim()));
      case FLOAT:
        return String.valueOf(Float.parseFloat(v));
      case DOUBLE:
        return String.valueOf(Double.parseDouble(v));
      case DECIMAL:
        Types.DecimalType d = (Types.DecimalType) type;
        BigDecimal n = new BigDecimal(v.trim()).setScale(d.scale(), RoundingMode.UNNECESSARY);
        if (n.precision() > d.precision()) {
          throw new IllegalArgumentException("数值超出精度 " + type);
        }
        return n.toPlainString();
      case DATE:
        return v.startsWith("0000-00-00") ? null : LocalDate.parse(v).toString();
      case TIMESTAMP:
        if (v.startsWith("0000-00-00")) {
          return null;
        }
        Timestamp.valueOf(v);
        return v;
      case BINARY: // Canal 用 ISO-8859-1 编码二进制列，Flink JSON 要求 base64
        return Base64.getEncoder().encodeToString(v.getBytes(StandardCharsets.ISO_8859_1));
      case STRING:
        return v;
      default:
        throw new IllegalArgumentException("不支持的类型 " + type);
    }
  }
}
