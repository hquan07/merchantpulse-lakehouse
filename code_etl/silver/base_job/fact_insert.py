"""Replace the configured complete partition scope in one Iceberg commit."""

from code_etl.shared.spark.base_job import BaseJob
from code_etl.shared.spark.overwrite import overwrite_result


class FactInsertJob(BaseJob):
    def run(self) -> int:
        return overwrite_result(self)


def main(argv=None):
    from code_etl.run_job import main as run_job_main

    return run_job_main(argv)


if __name__ == "__main__":
    raise SystemExit(main())
