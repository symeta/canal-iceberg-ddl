-- mode: upsert
-- 订单明细：干净 topic → ods.trade_orders。
-- ${columns:表} 和 ${names:表} 在启动时按 Iceberg 当前表结构展开，所以上游加列后不用改这个文件。
CREATE TEMPORARY TABLE src_orders (
  ${columns:trade_orders}
) WITH (
  'connector' = 'kafka',
  'topic'     = '${topic.clean}',
  ${kafka.options},
  ${startup:trade_orders},
  'format'    = 'canal-json',
  'canal-json.database.include' = '^trade$',
  'canal-json.table.include'    = '^orders$'
);

INSERT INTO lake.`${db.ods}`.trade_orders (${names:trade_orders})
SELECT ${names:trade_orders}
FROM src_orders;
