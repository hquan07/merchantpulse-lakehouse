"""Airflow DAG <schema>.<bảng> — <mô tả một dòng>.

Mẫu: chép vào airflow/dags/<silver|gold>/<schema>_<bảng>_dag.py. DAG chỉ khai báo lịch, không chứa logic:
sensor chờ cờ, cờ R/S và spark-submit đều do build_table_dag (airflow/plugins/table_dag.py) dựng từ YAML.
"""
from table_dag import build_table_dag

dag = build_table_dag(
    # YAML của bảng, tính từ code_etl/. Phụ thuộc (sensor) lấy từ source.tables của YAML, không khai ở đây.
    config="<silver/dim|silver/fact|gold/report|gold/mart>/<bảng>.yml",
    # Giờ thức dậy theo giờ VN (bảng lịch ở CLAUDE.md §5); thứ tự thật do sensor cờ quyết định.
    schedule="0 2 * * *",
    # True với SCD2: dim chỉ chạy tiến, ngày trước chưa xong thì ngày sau phải đợi.
    depends_on_past=False,
)
