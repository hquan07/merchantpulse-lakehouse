"""Iceberg regression fixtures, retained in a dedicated namespace; no source mutations."""
import os
import uuid
from dataclasses import replace
from datetime import date
from pyspark.sql import functions as F
from code_etl.shared.spark.spark_session import get_spark
from code_etl.shared.spark.base_job import JobContext
from code_etl.shared.spark.quality import DataQualityError,require_unique
from code_etl.shared.spark.overwrite import scope_predicate
from code_etl.shared.utils.yaml_loader import load_job_spec
from code_etl.silver.base_job.scd_type2 import ScdType2Job,ForwardOnlyError
from code_etl.bronze.base_job.ingestion_file import IngestionFileJob,SftpContractError

spark=get_spark('p4-isolated-regressions')
spark.sparkContext.setLogLevel('WARN')
suffix=uuid.uuid4().hex[:8]
ns='lakehouse.p4_validation'
spark.sql(f'CREATE NAMESPACE IF NOT EXISTS {ns}')
target=f'{ns}.scd_{suffix}'
spec=load_job_spec('silver/dim/dim_merchant_product.yml')
raw={**spec.raw,'sql':"SELECT * FROM fixture_source"}
spec=replace(spec,raw=raw)
spark.sql(f'''CREATE TABLE {target} (merchant_id STRING,product_code STRING,status STRING,
 start_date DATE,updated_at TIMESTAMP,effective_from DATE,effective_to DATE,is_current BOOLEAN,
 row_hash STRING,_updated_at TIMESTAMP) USING iceberg''')
def job(day,status):
 spark.sql(f"SELECT 'M1' merchant_id,'P1' product_code,'{status}' status, DATE '2026-01-01' start_date, TIMESTAMP '2026-11-30 12:00:00' updated_at").createOrReplaceTempView('fixture_source')
 j=ScdType2Job(spec,JobContext(spark,day,False,'p4-fixture'));j.target=target
 return j
try:
 d1=date(2026,11,29);d2=date(2026,11,30)
 job(d1,'ACTIVE').run()
 job(d2,'CLOSED').run()
 job(d2,'CLOSED').run()
 rows=spark.sql(f'SELECT status,effective_from,effective_to,is_current FROM {target} ORDER BY effective_from').collect()
 assert len(rows)==2 and rows[0].effective_to==d2 and not rows[0].is_current and rows[1].is_current
 assert spark.sql(f"SELECT status FROM {target} WHERE DATE '2026-11-29' >= effective_from AND DATE '2026-11-29' < effective_to").first()[0]=='ACTIVE'
 try:job(d1,'ACTIVE').run();raise AssertionError('Backward run accepted')
 except ForwardOnlyError:pass
 try:job(d2,'ACTIVE').run();raise AssertionError('Changed same-day snapshot accepted')
 except DataQualityError:pass
 assert spark.table(target).count()==2
 print('PASS SCD2 change, composite key, retry, PIT, backward and same-day guards')
 # Explicit empty overwrite clears only its own fixture partition.
 t=f'{ns}.empty_{suffix}'
 spark.sql(f'CREATE TABLE {t} (txn_date DATE, value INT) USING iceberg PARTITIONED BY (days(txn_date))')
 spark.sql("SELECT DATE '2026-11-29' txn_date,1 value UNION ALL SELECT DATE '2026-11-30',2").writeTo(t).append()
 spark.table(t).filter('false').writeTo(t).overwrite(F.expr(scope_predicate('previous_day',d2)))
 assert spark.table(t).count()==1 and spark.table(t).first().txn_date==d2
 print('PASS empty overwrite and untouched adjacent partition')
 try:require_unique(spark.sql('SELECT 1 k UNION ALL SELECT 1'),'k'.split(),t);raise AssertionError('Duplicate accepted')
 except DataQualityError:pass
 # Invalid amount would previously cast to null while a zero trailer passed.
 lines=spark.createDataFrame([('H|settlement|20261130','fixture'),('merchant_id,gross','fixture'),('M1,broken','fixture'),('T|1|0.00','fixture')],['value','_source_file'])
 try:IngestionFileJob._parse_body(lines,[{'name':'merchant_id','type':'string'},{'name':'gross','type':'decimal(18,2)'}]);raise AssertionError('Malformed accepted')
 except SftpContractError:pass
 try:require_unique(spark.sql('SELECT cast(NULL AS int) k'),['k'],t);raise AssertionError('Null key accepted')
 except DataQualityError:pass
 print('PASS duplicate/null keys and malformed SFTP rejected')
 from code_etl.shared.business.pii import mask_name,mask_phone
 masked=spark.sql('SELECT '+mask_name("'Quan'")+' n, '+mask_phone("'0912345678'")+' p').first()
 assert masked.n=='Q**' and masked.p=='091****678'
 salt=os.environ['PII_HASH_SALT']
 q=spark.sql("SELECT pii_owner_key('0912345678') a,pii_owner_key('+84912345678') b")
 assert salt not in q._jdf.queryExecution().toString()
 v=q.first();assert v.a==v.b and len(v.a)==64
 print('PASS normalized salted hash and no salt in query plan')
 print('FIXTURE_NAMESPACE',ns,'suffix',suffix)
finally:spark.stop()
