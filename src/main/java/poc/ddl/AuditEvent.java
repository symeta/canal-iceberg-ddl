package poc.ddl;

/** 一条 DDL 或结构变更的审计记录。 */
public class AuditEvent {
  /** topic-分区-offset-序号：作业重启重放时保持不变，用于去重。 */
  public String auditId;
  public long eventMs;
  public String sourceTable;
  public String event;
  public String action;
  public boolean alert;
  public String detail;
  public String ddlSql;
  public String kafkaTopic;
  public int kafkaPartition;
  public long kafkaOffset;

  public AuditEvent() {}
}
