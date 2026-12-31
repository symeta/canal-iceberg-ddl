package poc.ddl;

/** Kafka 里的一条原始消息。 */
public class RawEvent {
  public String topic;
  public int partition;
  public long offset;
  public long ingestMs;
  public String payload;
  /** 以下由 ParseFunction 填充；解析失败时 type 为 PARSE_ERROR。 */
  public String tableKey = "";
  public String type = "";
  public boolean ddl;
  public long eventMs;

  public RawEvent() {}

  public RawEvent(String topic, int partition, long offset, long ingestMs, String payload) {
    this.topic = topic;
    this.partition = partition;
    this.offset = offset;
    this.ingestMs = ingestMs;
    this.payload = payload;
  }
}
