#!/usr/bin/env python3
"""生成模拟的 Canal flatMessage。测试、本地演示和云上造数 Lambda 共用 scenarios/ 下的文件。"""
import json, pathlib

OUT = pathlib.Path(__file__).parent / "scenarios"
clock = 1767000000000
seq = 0


def msg(table, typ, sql="", ddl=False, types=None, data=None, old=None, pk=("id",)):
    global clock, seq
    clock += 1000
    seq += 1
    return {"id": seq, "database": "trade", "table": table, "type": typ, "isDdl": ddl, "sql": sql,
            "es": clock, "ts": clock + 50, "pkNames": None if ddl else list(pk),
            "mysqlType": types, "sqlType": None, "data": data, "old": old}


def ddl(table, typ, sql):
    return msg(table, typ, sql, ddl=True)


def dml(table, typ, types, *rows, old=None):
    data = [{k: None if v is None else str(v) for k, v in zip(types, r)} for r in rows]
    return msg(table, typ, types=types, data=data, old=old)


def save(name, *msgs):
    (OUT / f"{name}.jsonl").write_text("".join(json.dumps(m, ensure_ascii=False) + "\n" for m in msgs))


OUT.mkdir(exist_ok=True)
for f in OUT.glob("*.jsonl"):
    f.unlink()

users = {"id": "bigint(20)", "name": "varchar(64)"}
o = {"id": "bigint(20)", "amount": "int(11)", "status": "varchar(16)", "created_at": "datetime"}

save("01-init",
     ddl("orders", "CREATE", "CREATE TABLE orders (id bigint PRIMARY KEY, amount int, status varchar(16), created_at datetime)"),
     dml("orders", "INSERT", o, (1, 100, "NEW", "2026-12-01 10:00:00"), (2, 200, "NEW", "2026-12-01 10:05:00"), (3, 300, "NEW", "2026-12-01 10:10:00")),
     dml("users", "INSERT", users, (1, "alice")))
save("02-dml",
     dml("orders", "UPDATE", o, (1, 100, "PAID", "2026-12-01 10:00:00"), old=[{"status": "NEW"}]),
     dml("orders", "DELETE", o, (2, 200, "NEW", "2026-12-01 10:05:00")))

o = {**o, "coupon": "varchar(32)"}
save("03-add-column",
     ddl("orders", "ALTER", "ALTER TABLE orders ADD COLUMN coupon varchar(32)"),
     dml("orders", "INSERT", o, (4, 400, "NEW", "2026-12-02 09:00:00", "XMAS")))

o = {**o, "amount": "bigint(20)"}
save("04-widen-type",
     ddl("orders", "ALTER", "ALTER TABLE orders MODIFY COLUMN amount bigint"),
     dml("orders", "INSERT", o, (5, 5000000000, "NEW", "2026-12-02 10:00:00", None)))

o = {k: v for k, v in o.items() if k != "status"}
save("05-drop-column",
     ddl("orders", "ALTER", "ALTER TABLE orders DROP COLUMN status"),
     dml("orders", "INSERT", o, (6, 600, "2026-12-03 09:00:00", None)))

o = {("coupon_code" if k == "coupon" else k): v for k, v in o.items()}
save("06-rename-column",
     ddl("orders", "ALTER", "ALTER TABLE orders CHANGE COLUMN coupon coupon_code varchar(32)"),
     dml("orders", "INSERT", o, (7, 700, "2026-12-03 10:00:00", "NEWYEAR")))

o = {**o, "amount": "varchar(32)"}
save("07-incompatible-type",
     ddl("orders", "ALTER", "ALTER TABLE orders MODIFY COLUMN amount varchar(32)"),
     dml("orders", "INSERT", o, (8, "88.50 USD", "2026-12-04 09:00:00", None)))

save("08-drop-partition", ddl("orders", "ALTER", "ALTER TABLE orders DROP PARTITION p202611"))
save("09-truncate", ddl("orders", "TRUNCATE", "TRUNCATE TABLE orders"))
save("10-drop-table", ddl("orders", "ERASE", "DROP TABLE orders"))

n = {"id": "bigint(20)", "title": "varchar(64)"}
save("11-recreate-table",
     ddl("orders", "CREATE", "CREATE TABLE orders (id bigint PRIMARY KEY, title varchar(64))"),
     dml("orders", "INSERT", n, (1, "这是新表的数据，不应覆盖旧订单 1")),
     dml("users", "INSERT", users, (2, "bob")))
