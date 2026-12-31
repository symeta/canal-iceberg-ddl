package poc.ddl;

import org.apache.flink.api.common.functions.MapFunction;

/** 补上库表名、类型等信息。解析失败不让作业失败，原文仍会进 raw 表。 */
public class ParseFunction implements MapFunction<RawEvent, RawEvent> {
  public static final String PARSE_ERROR = "PARSE_ERROR";

  @Override
  public RawEvent map(RawEvent e) {
    try {
      CanalMessage m = CanalMessage.parse(e.payload);
      e.tableKey = m.key();
      e.type = m.type;
      e.ddl = m.ddl;
      e.eventMs = m.es;
    } catch (Exception ex) {
      e.type = PARSE_ERROR;
    }
    return e;
  }
}
