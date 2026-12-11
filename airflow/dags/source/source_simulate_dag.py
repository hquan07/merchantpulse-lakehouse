"""Giả lập hệ thống nguồn (D20): mỗi run đóng vai một ngày nghiệp vụ.

Master (core.merchant/store/account, Oracle) bị ghi đè bằng trạng thái cuối ngày, payment_txn append,
2 file switch đẩy lên SFTP. Xong nguồn nào thì ghi cờ source.<core|mdm|switch> = S.
Job Bronze dùng cờ này để kiểm nguồn đang đứng đúng cob_dt; DAG Bronze không chờ.

DAG KHÔNG có lịch (D22): lịch sử tới ngày cắt do seed-history dựng sẵn, các ngày sau trigger tay.
Trigger kèm config {"logical_date": "YYYY-MM-DD"} để chọn ngày; bỏ trống thì sinh ngày kế tiếp của nguồn.

Lệnh tự từ chối khi nguồn chưa seed, ngày bị nhảy cóc, hoặc Bronze ngày D chưa xong mà yêu cầu sinh D+1
(để master chưa được lấy không bị ghi đè). Khi từ chối, task fail ngay, không retry (chạy lại vẫn bị từ chối),
và dòng lỗi của task trên Airflow là lý do kèm cách xử lý.
"""
from __future__ import annotations

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import PythonOperator

from common import DEFAULT_ARGS, PROJECT, START_DATE


def _sim_day(sim_date: str, run_id: str) -> None:
    """Gọi `data_generator.cli sim-day`; import muộn để parse DAG không chạm generator hay DB."""
    import os

    from airflow.exceptions import AirflowException, AirflowFailException

    from data_generator.cli import SimulateRefused, run

    os.environ["ETL_RUN_ID"] = run_id  # cờ source.* ghi run_id này, như các DAG khác
    args = ["sim-day", "--config", f"{PROJECT}/data_generator/config.yml",
            "--out-dir", f"{PROJECT}/data_generator/out/sftp"]
    if sim_date:
        args += ["--date", sim_date]
    try:
        code = run(args)
    except SimulateRefused as e:
        raise AirflowFailException(f"Nguồn từ chối sinh dữ liệu. {e}") from None
    if code:
        raise AirflowException(f"sim-day kết thúc với mã {code}")

with DAG(
    dag_id="source_simulate_dag",
    description="Giả lập nguồn core, mdm, switch cho một ngày nghiệp vụ",
    schedule=None,  # chỉ trigger tay (D22)
    start_date=START_DATE,
    catchup=False,
    max_active_runs=2,
    default_args=DEFAULT_ARGS,
    tags=["source", "simulator"],
    params={
        "logical_date": Param(
            None, type=["null", "string"], format="date", title="Ngày dữ liệu cần sinh",
            description="Bỏ trống để sinh ngày kế tiếp. Chỉ sinh được ngày đang đứng hoặc ngày kế tiếp.",
        ),
    },
) as dag:
    # ngày đi qua tham số Python, không ghép vào chuỗi lệnh shell (conf của trigger là dữ liệu nhập tay)
    PythonOperator(
        task_id="sim_day",
        python_callable=_sim_day,
        op_kwargs={
            # không dùng COB_DT: run trigger tay không truyền ngày thì data interval là lúc bấm nút
            "sim_date": "{{ (dag_run.conf or {}).get('cob_dt') or (dag_run.conf or {}).get('logical_date') or '' }}",
            "run_id": "{{ run_id }}",
        },
    )
