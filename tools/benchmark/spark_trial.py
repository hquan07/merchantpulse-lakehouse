"""Disposable local Iceberg trial. Run only through tools.benchmark.scale."""

import json
import shutil
import sys
import tempfile
import time
from pathlib import Path

from pyspark.sql import SparkSession

root = Path(tempfile.mkdtemp(prefix="mp-p2c-"))
events = root / "events"
events.mkdir()
n = int(sys.argv[1])
seed = 712
spark = (
    SparkSession.builder.master("local[2]")
    .appName("mp-p2c")
    .config("spark.ui.enabled", "false")
    .config("spark.sql.catalog.trial", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.trial.type", "hadoop")
    .config("spark.sql.catalog.trial.warehouse", (root / "warehouse").as_uri())
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.shuffle.partitions", "8")
    .config("spark.sql.session.timeZone", "Asia/Ho_Chi_Minh")
    .config("spark.eventLog.enabled", "true")
    .config("spark.eventLog.dir", events.as_uri())
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")
sql = spark.sql
result = dict(rows=n, seed=seed, version=spark.version, times_ms={}, plans={})


def run(name, query):
    if shutil.disk_usage(root).free < 20 * 2**30:
        raise RuntimeError("Disk reserve")
    start = time.monotonic()
    rows = sql(query).collect()
    result["times_ms"].setdefault(name, []).append(round(1000 * (time.monotonic() - start), 2))
    return rows


def profile(query):
    return (
        sql(f"""SELECT count(*) n, sum(amount) amount,
       sum(cast(xxhash64(*) as decimal(38,0))) digest FROM ({query})""")
        .first()
        .asDict()
    )


sql(f"""CREATE TEMP VIEW src AS SELECT id,cast(id%7 as int) d,
    IF(pmod(xxhash64(id,{seed}),100)<20,0,1+pmod(xxhash64(id,13),9999)) merchant,
    cast(1000*(1+pmod(xxhash64(id,14),900)) AS decimal(18,2)) amount,
    CASE WHEN pmod(xxhash64(id,15),1000)<15 THEN 'REFUND'
    WHEN pmod(xxhash64(id,16),100)<3 THEN 'FAILED' ELSE 'SUCCESS' END state,
    pmod(xxhash64(id,17),1000)<5 late FROM range(0,{n},1,8)""")
for table in ("bronze", "silver", "ingest"):
    sql(f"CREATE TABLE trial.db.{table} USING iceberg PARTITIONED BY (d) AS SELECT * FROM src WHERE false")
sql(
    "CREATE TABLE trial.db.gold (d int, merchant bigint, amount decimal(28,2), cnt bigint) "
    "USING iceberg PARTITIONED BY (d)"
)
for i in range(3):
    run("ingest_day", "INSERT OVERWRITE trial.db.ingest SELECT * FROM src WHERE d=6")
    run("backfill_7d", "INSERT OVERWRITE trial.db.bronze SELECT * FROM src")
    run(
        "silver_merge",
        """MERGE INTO trial.db.silver s USING trial.db.bronze b ON s.d=b.d AND s.id=b.id
        WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *""",
    )
    run(
        "gold_refresh",
        """INSERT OVERWRITE trial.db.gold SELECT d,merchant,sum(amount),count(*)
        FROM trial.db.silver WHERE state='SUCCESS' GROUP BY d,merchant""",
    )
    print("ROUND", i, flush=True)
source = profile("SELECT * FROM src")
if profile("SELECT * FROM trial.db.silver") != source or profile("SELECT * FROM trial.db.bronze") != source:
    raise ValueError("Silver parity")
if profile("SELECT * FROM trial.db.ingest") != profile("SELECT * FROM src WHERE d=6"):
    raise ValueError("Ingest parity")
gold = profile("SELECT * FROM trial.db.gold")
if gold != profile(
    "SELECT d,merchant,sum(amount) amount,count(*) cnt FROM src WHERE state='SUCCESS' GROUP BY d,merchant"
):
    raise ValueError("Gold parity")
result.update(
    source=source,
    gold=gold,
    distribution=sql("""SELECT count_if(merchant=0) hot,count_if(late) late,
    count_if(state='REFUND') refunds,count_if(state='FAILED') failed,count(distinct merchant) merchants,
    count(distinct merchant%32) mcc FROM trial.db.silver""")
    .first()
    .asDict(),
)
sql("CREATE TEMP VIEW dim AS SELECT id merchant,id%32 mcc FROM range(10000)")


def compare(name, query, expected=None):
    plan = sql(query)._jdf.queryExecution().executedPlan().toString()
    result["plans"][name] = [
        x.strip()[:200]
        for x in plan.splitlines()
        if any(token in x for token in ["Join", "BatchScan", "AdaptiveSparkPlan", "Exchange"])
    ]
    for _ in range(4):
        rows = sorted(str(r) for r in run(name, query))
        if expected is not None and rows != expected:
            raise ValueError(name + " parity")
        expected = rows
    return expected


all_days = compare("scan_all", "SELECT sum(IF(d=6,amount,0)) amount FROM trial.db.silver")
compare("prune", "SELECT sum(amount) amount FROM trial.db.silver WHERE d=6", all_days)
sql("SET spark.sql.autoBroadcastJoinThreshold=-1")
sql("SET spark.sql.adaptive.enabled=false")
join = """SELECT mcc,sum(amount) amount,count(*) cnt FROM trial.db.silver s JOIN dim m
 ON s.merchant=m.merchant GROUP BY mcc"""
expected = compare("sort_merge", join)
sql("SET spark.sql.adaptive.enabled=true")
compare("aqe", join, expected)
sql("SET spark.sql.autoBroadcastJoinThreshold=1048576")
compare("broadcast", join, expected)
sql("SET spark.sql.autoBroadcastJoinThreshold=-1")
compare(
    "preaggregate",
    """SELECT mcc,sum(total) amount,sum(n) cnt FROM
    (SELECT merchant,sum(amount) total,count(*) n FROM trial.db.silver GROUP BY merchant) s
    JOIN dim m ON s.merchant=m.merchant GROUP BY mcc""",
    expected,
)
result["storage"] = {}
for table in ("ingest", "bronze", "silver", "gold"):
    files = sql(f"SELECT count(*) files,sum(file_size_in_bytes) bytes FROM trial.db.{table}.files").first().asDict()
    files["snapshots"] = sql(f"SELECT count(*) n FROM trial.db.{table}.snapshots").first().n
    result["storage"][table] = files
result["warehouse_bytes"] = sum(f.stat().st_size for f in (root / "warehouse").rglob("*") if f.is_file())
spark.stop()
totals = dict(cpu_ns=0, spill_bytes=0, shuffle_written=0, shuffle_read=0, input_bytes=0)
for path in events.glob("*"):
    if not path.is_file() or path.name.startswith("."):
        continue
    with path.open() as stream:
        for line in stream:
            if "SparkListenerTaskEnd" not in line:
                continue
            m = json.loads(line)["Task Metrics"]
            totals["cpu_ns"] += m["Executor CPU Time"]
            totals["spill_bytes"] += m["Disk Bytes Spilled"]
            totals["input_bytes"] += m["Input Metrics"]["Bytes Read"]
            totals["shuffle_written"] += m["Shuffle Write Metrics"]["Shuffle Bytes Written"]
            read = m["Shuffle Read Metrics"]
            totals["shuffle_read"] += read["Local Bytes Read"] + read["Remote Bytes Read"]
result["tasks"] = totals
print("RESULT " + json.dumps(result, default=str), flush=True)
