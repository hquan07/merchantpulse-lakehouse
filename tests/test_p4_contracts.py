"""Regression checks independent of Docker, executed with Python 3.11."""
import os
import unittest
from datetime import date
from unittest.mock import patch
from code_etl.shared.utils.yaml_loader import load_job_specs, topo_sort
from code_etl.shared.utils.sql_renderer import render_sql
from code_etl.shared.spark.overwrite import scope_predicate

class Contracts(unittest.TestCase):
    def test_all_batch_configs_render(self):
        with patch.dict(os.environ, {'PII_HASH_SALT': 'test-only-salt'}):
            for spec in topo_sort(load_job_specs('bronze,silver,gold')):
                for key in ['sql']:
                    if key in spec.raw:
                        sql = render_sql(spec.raw[key], {'cob_dt':'2026-11-30','cob_dt_prev':'2026-11-29',
                            'cob_dt_next':'2026-12-01','cob_dt_compact':'20261130',**spec.raw.get('params',{})})
                        self.assertNotIn('test-only-salt', sql)
                        self.assertNotIn('${env:', sql)
    def test_partition_boundary(self):
        scope=scope_predicate('periods',date(2026,12,1),1)
        self.assertIn("DATE '2026-11-30'",scope)
        self.assertIn("DATE '2026-11-01'",scope)
        self.assertIn("DATE '2026-12-01'",scope)
        self.assertNotIn("DATE '2026-10-01'",scope)
    def test_missing_salt_refused(self):
        with patch.dict(os.environ,{},clear=True):
            with self.assertRaises(RuntimeError):render_sql('{{ owner_key(owner_phone) }}')

if __name__=='__main__':unittest.main()
