"""Compare two Parquet layouts inside an offline, disposable Spark container."""

import json
import tempfile
from pathlib import Path
from statistics import median
from time import perf_counter

from pyspark.sql import SparkSession

spark = SparkSession.builder.master("local[2]").config("spark.ui.enabled", "false").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
root = Path(tempfile.mkdtemp(prefix="mp-p2c-layout-"))
src = spark.sql("""SELECT id, pmod(xxhash64(id,712),10000) merchant,
  cast(pmod(xxhash64(id,14),900)*1000+1000 AS decimal(18,2)) amount
  FROM range(0,1000000,1,32)""")
result = {}
reference = None
for key, count in [("small", 32), ("compact", 2)]:
    path = root / key
    start = perf_counter()
    src.coalesce(count).write.parquet(str(path))
    write = round((perf_counter() - start) * 1000, 2)
    files = list(path.glob("*.parquet"))
    spark.read.parquet(str(path)).createOrReplaceTempView("layout")
    times = []
    for _ in range(5):
        start = perf_counter()
        row = (
            spark.sql("""SELECT count(*) n,sum(amount) amount,
            sum(cast(xxhash64(*) as decimal(38,0))) digest FROM layout""")
            .first()
            .asDict()
        )
        times.append(round((perf_counter() - start) * 1000, 2))
        if reference is not None and row != reference:
            raise ValueError("Layout mismatch")
        reference = row
    result[key] = dict(
        files=len(files),
        bytes=sum(f.stat().st_size for f in files),
        write_ms=write,
        read_ms=times,
        warm_median_ms=median(times[1:]),
        control=row,
    )
spark.stop()
print(json.dumps(result, default=str))
