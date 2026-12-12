"""Replace an explicit complete partition scope, including an empty result, atomically."""
from datetime import timedelta
from pyspark.sql import functions as F

def scope_predicate(scope, day, lookback=1):
    if scope == 'snapshot':
        return f"cob_dt = DATE '{day}'"
    if scope == 'previous_day':
        return f"txn_date = DATE '{day - timedelta(days=1)}'"
    first = day - timedelta(days=lookback)
    if scope == 'daily':
        return f"txn_date BETWEEN DATE '{first}' AND DATE '{day}'"
    if scope == 'periods':
        anchors = [day - timedelta(days=i) for i in range(lookback + 1)]
        starts = {'D': anchors, 'W': [a - timedelta(days=a.weekday()) for a in anchors],
                  'M': [a.replace(day=1) for a in anchors]}
        return ' OR '.join(
            f"(period_type = '{kind}' AND period_start IN (" +
            ','.join(f"DATE '{a}'" for a in sorted(set(days))) + '))'
            for kind, days in starts.items())
    raise ValueError(f'Unknown overwrite scope: {scope}')

def overwrite_result(job):
    result = job.read_sql().cache()
    try:
        n = result.count()
        predicate = scope_predicate(job.config['target']['overwrite_scope'], job.ctx.cob_dt,
                                    job.config.get('params', {}).get('lookback_days', 1))
        result.writeTo(job.target).overwrite(F.expr(predicate))
        job.log.info('%s: replaced explicit partition scope, %d rows', job.target, n)
        return n
    finally:
        result.unpersist()
