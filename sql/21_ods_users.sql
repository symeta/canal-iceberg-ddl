-- mode: upsert
-- 用户明细：手写字段的写法。上游加列时表里会多出该列，但要在这里补上字段才会有值。
CREATE TEMPORARY TABLE src_users (
  id   BIGINT,
  name STRING
) WITH (
  'connector' = 'kafka',
  'topic'     = '${topic.clean}',
  ${kafka.options},
  ${startup:trade_users},
  'format'    = 'canal-json',
  'canal-json.database.include' = '^trade$',
  'canal-json.table.include'    = '^users$'
);

INSERT INTO lake.`${db.ods}`.trade_users (id, name)
SELECT id, name
FROM src_users;
