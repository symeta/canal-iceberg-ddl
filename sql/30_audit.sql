-- mode: upsert
-- DDL 审计：审计 topic → ops.ddl_audit。按 audit_id 去重。
CREATE TEMPORARY TABLE src_audit (
  audit_id STRING, event_ms BIGINT, source_table STRING, event STRING, action STRING, alert BOOLEAN,
  detail STRING, ddl_sql STRING, kafka_topic STRING, kafka_partition INT, kafka_offset BIGINT
) WITH (
  'connector' = 'kafka',
  'topic'     = '${topic.audit}',
  ${kafka.options},
  ${startup:audit},
  'format'    = 'json'
);

INSERT INTO lake.`${db.ops}`.ddl_audit
SELECT audit_id, TO_TIMESTAMP_LTZ(event_ms, 3), source_table, event, action, alert,
       detail, ddl_sql, kafka_topic, kafka_partition, kafka_offset
FROM src_audit;
