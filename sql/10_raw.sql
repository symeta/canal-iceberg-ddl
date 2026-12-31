-- mode: append
-- 原始消息落表：原始 topic → raw.canal_events。包含 DDL 和坏消息，只追加。
CREATE TEMPORARY TABLE src_raw (
  payload           STRING,
  kafka_topic       STRING           METADATA FROM 'topic'     VIRTUAL,
  kafka_partition   INT              METADATA FROM 'partition' VIRTUAL,
  kafka_offset      BIGINT           METADATA FROM 'offset'    VIRTUAL,
  kafka_time        TIMESTAMP_LTZ(3) METADATA FROM 'timestamp' VIRTUAL
) WITH (
  'connector' = 'kafka',
  'topic'     = '${topic.raw}',
  ${kafka.options},
  ${startup},
  'format'    = 'raw'
);

INSERT INTO lake.`${db.raw}`.canal_events
SELECT
  kafka_time                                                          AS ingest_time,
  TO_TIMESTAMP_LTZ(CAST(JSON_VALUE(payload, '$.es') AS BIGINT), 3)    AS event_time,
  LOWER(JSON_VALUE(payload, '$.database') || '.' || JSON_VALUE(payload, '$.table')) AS source_table,
  JSON_VALUE(payload, '$.type')                                       AS type,
  JSON_VALUE(payload, '$.isDdl' RETURNING BOOLEAN)                    AS is_ddl,
  payload, kafka_topic, kafka_partition, kafka_offset
FROM src_raw;
