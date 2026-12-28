"""Write guards. Never include row values (possibly PII) in error messages."""

from functools import reduce

from pyspark.sql import functions as F


class DataQualityError(ValueError):
    pass


def require_unique(df, keys, table):
    if df.filter(reduce(lambda a, b: a | b, (F.col(k).isNull() for k in keys))).limit(1).count():
        raise DataQualityError(f"{table}: null business key ({', '.join(keys)})")
    if df.groupBy(*keys).count().filter("count > 1").limit(1).count():
        raise DataQualityError(f"{table}: duplicate business key ({', '.join(keys)})")
