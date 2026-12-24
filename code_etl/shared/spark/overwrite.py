"""Replace an explicit complete partition scope, including an empty result, atomically."""
from datetime import timedelta

from pyspark.sql import functions as F

from code_etl.shared.spark.iceberg_utils import fq
from code_etl.shared.spark.quality import DataQualityError


def scope_predicate(scope, day, days):
    """SQL condition of the partitions a run replaces. `days` comes from dates.recalc_days."""
    if scope == 'snapshot':
        return f"cob_dt = DATE '{day}'"
    if scope in ('previous_day', 'daily'):
        return 'txn_date IN (' + ', '.join(f"DATE '{d}'" for d in days) + ')'
    if scope == 'periods':
        starts = {'D': days, 'W': [a - timedelta(days=a.weekday()) for a in days],
                  'M': [a.replace(day=1) for a in days]}
        return ' OR '.join(
            f"(period_type = '{kind}' AND period_start IN (" +
            ','.join(f"DATE '{a}'" for a in sorted(set(values))) + '))'
            for kind, values in starts.items())
    raise ValueError(f'Unknown overwrite scope: {scope}')


def find_late_days(job):
    """Transaction days older than the normal window that received rows in this run's arrivals.

    Only rows that arrived two or more days late count: a one-day delay is already inside the normal window.
    """
    source = (job.config.get('source') or {}).get('late_arrivals')
    if not source:
        return []
    normal = job.recalc_days()
    # previous_day reconciles D-1 from D, so its first arrival day is one later than its first transaction day
    first = normal[0] + timedelta(days=job.config['target']['overwrite_scope'] == 'previous_day')
    column = job.render(source['date'])
    where = source.get('where', 'true')
    found = job.spark.sql(f"""
        SELECT DISTINCT {column} FROM {fq(source['table'])}
        WHERE cob_dt BETWEEN DATE '{first}' AND DATE '{job.ctx.cob_dt}'
          AND {column} < date_sub(cob_dt, 1) AND {where}""").collect()
    return sorted({row[0] for row in found} - set(normal))


def overwrite_result(job):
    job.late_days = sorted({*find_late_days(job), *job.ctx.changed_days})
    if job.late_days:
        job.log.info('%s: late or changed transactions, also replacing %s', job.target,
                     [str(d) for d in job.late_days])
    result = job.read_sql().cache()
    try:
        n = result.count()
        predicate = scope_predicate(job.config['target']['overwrite_scope'], job.ctx.cob_dt, job.recalc_days())
        # A row outside the replaced partitions would be appended again on every rerun.
        stray = result.filter(F.expr(f'NOT coalesce(({predicate}), false)')).count()
        if stray:
            raise DataQualityError(f'{job.target}: {stray} rows fall outside the partitions being replaced')
        result.writeTo(job.target).overwrite(F.expr(predicate))
        job.log.info('%s: replaced explicit partition scope, %d rows', job.target, n)
        return n
    finally:
        result.unpersist()
