# Kiểm thử MerchantPulse

Bộ kiểm thử Python được tổ chức theo chức năng. Các test hợp đồng và hồi quy từ các phase trước được giữ trong nhóm tương ứng.

| File | Phạm vi |
|---|---|
| test_batch.py | Cấu hình batch, SCD2, phân vùng và file nguồn |
| test_cdc.py | Hợp đồng sự kiện, generator, danh mục và phép tổng hợp |
| test_cdc_service.py | Checkpoint, replay, cửa sổ và vòng đời publisher |
| test_dashboard.py | API, cache, CSV và chuỗi realtime |
| test_workflow.py | Hồ sơ xử lý, lịch sử và xung đột |
| test_insights.py | Features, tín hiệu, API và công bố kết quả |
| test_insights_models.py | Forecast, profile và Autoencoder |
| test_quality.py | Điều kiện kiểm tra chất lượng |
| test_operations.py | Launcher, monitoring, isolation và các công cụ vận hành |
| test_acceptance.py | Công cụ nghiệm thu và session cô lập |
| test_benchmark.py | Điều kiện benchmark |
| test_auth.py, test_security.py | Đăng nhập, phân quyền, tài khoản dịch vụ |
| test_catalog.py, test_kafka_ui.py, test_kpi_alerts.py | Catalog Iceberg, Kafka UI, ngưỡng cảnh báo KPI |
| test_pipeline.py | YAML của từng bảng, thứ tự phụ thuộc, DAG (phần DAG cần Airflow) |
| test_spark_data.py | Số liệu qua Spark và Iceberg thật |
| test_code_rules.py | Quy ước của mã nguồn: import và tên công cụ phải tồn tại, sự thật ghi ở hai nơi phải khớp, giao thức Trino dùng chung |

## Chạy test

Chạy từ repository root với Python 3.11 và dependencies của các thành phần đang kiểm tra. [`requirements.txt`](requirements.txt) có đủ thư viện của cả bộ, gồm PySpark và thư viện mô hình. Dùng venv riêng để không lẫn với venv của dashboard:

```bash
python3.11 -m venv .venv-tests
.venv-tests/bin/pip install -r tests/requirements.txt
.venv-tests/bin/python -m unittest discover -s tests -v
.venv-tests/bin/ruff check .
```

Chạy riêng một nhóm:

```bash
.venv-tests/bin/python -m unittest tests.test_cdc tests.test_cdc_service -v
```

Test nào thiếu môi trường thì tự bỏ qua: `test_spark_data.py` cần Java và jar Iceberg (`MP_ICEBERG_JAR`), phần DAG của `test_pipeline.py` cần Airflow. [CI](../.github/workflows/ci.yml) chạy đủ các nhóm này. `test_cdc.py` so với tag `v0.1.0`, nên clone cần có tag.

Nếu thiếu NumPy, discovery bỏ qua nhóm mô hình. Hai test PostgreSQL của generator chỉ bật khi P10_TEST_DATABASE=isolated và nguồn thử đã được xác minh theo runbook CDC.

## Bài tích hợp riêng

- spark_scd2_integration.py chạy JDBC, Bronze, SCD2 và Gold trên nguồn dùng một lần.
- spark_iceberg_regressions.py chạy các fixture Iceberg trong namespace riêng.
- dashboard_browser.cjs giữ bài kiểm tra trình duyệt của giao diện Flask.
- cdc_payment_event.json giữ mẫu CDC dùng cho hợp đồng và replay.

Hai script Spark có thao tác ghi trong môi trường thử. Cách chuẩn bị và gọi chúng nằm trong [runbook batch](../docs/runbooks/batch_window.md). Test giao diện Next.js tiếp tục nằm ở frontend/tests.

Việc gộp file giữ nguyên các trường hợp kiểm thử. Tên phase vẫn có thể xuất hiện trong fixture hoặc tên lớp khi chúng xác định hợp đồng lịch sử.
