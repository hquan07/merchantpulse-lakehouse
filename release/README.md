# Hồ sơ nghiệm thu theo mốc

Thư mục này lưu kết quả đo, bằng chứng và giới hạn của từng mốc phát triển. **Đây không phải bản cài.** Để cài dự án, xem [cài đặt và chạy](../docs/how_to_run.md).

Tên thư mục là mốc công việc. Chỉ hai mốc đầu đã gắn tag Git:

| Mốc | Nội dung | Trạng thái |
|---|---|---|
| [v0.1.0](v0.1.0/README.md) | Batch 61 ngày và dashboard | Đã phát hành, tag `v0.1.0` |
| [v0.2.0](v0.2.0/README.md) | CDC qua Debezium, Kafka, Spark Streaming | Đã phát hành, tag `v0.2.0` |
| [v0.3.0](v0.3.0/README.md) | Dashboard Next.js, Insights, CDC realtime | Mốc nội bộ, không có tag |
| [v0.4.0](v0.4.0/MONITORING.md) | Giám sát | Mốc nội bộ, không có tag |
| [v0.5.0](v0.5.0/STREAMING.md) | Độ trễ CDC tới dashboard | Mốc nội bộ, không có tag |
| [v0.6.0](v0.6.0/DATA_QUALITY.md) | Chất lượng và truy vết dữ liệu | Mốc nội bộ, không có tag |
| [v0.8.0](v0.8.0/BENCHMARK.md) | Benchmark 1 – 10 triệu dòng | Mốc nội bộ, không có tag |
| [v1.0.0](v1.0.0/STATUS.md) | Nạp cả năm, lịch tự động, giám sát 24 giờ | **Chưa phát hành** |

Không có mốc v0.7.0. Mã mới hơn tag `v0.2.0` nằm trên nhánh `main`.

## Tên cũ và tên mới

Tới tháng 12/2026, nhiều file đặt tên theo giai đoạn phát triển (P3 – P10, D1, D2). Hồ sơ của mốc cũ, tên file bằng chứng và slide vẫn có thể ghi tên cũ. Dùng bảng này để tra lại. Công cụ CDC có [bảng riêng](../tools/cdc/README.md#tên-công-cụ).

**Tài liệu**

| Tên cũ | Tên mới |
|---|---|
| `docs/runbooks/p3_batch_demo.md` | [`docs/runbooks/single_day_batch.md`](../docs/runbooks/single_day_batch.md) |
| `docs/runbooks/p4_batch.md` | [`docs/runbooks/batch_window.md`](../docs/runbooks/batch_window.md) |
| `docs/runbooks/p5_dashboard.md` | [`docs/runbooks/dashboard.md`](../docs/runbooks/dashboard.md) |
| `frontend/D1.md` | [`frontend/FILTERS_AND_FRESHNESS.md`](../frontend/FILTERS_AND_FRESHNESS.md) |
| `frontend/D2.md` | [`frontend/ALERT_WORKFLOW.md`](../frontend/ALERT_WORKFLOW.md) |
| `tools/cdc/P8.md` | [`tools/cdc/ICEBERG_SINK.md`](../tools/cdc/ICEBERG_SINK.md) |
| `tools/cdc/P10.md` | [`tools/cdc/REALTIME.md`](../tools/cdc/REALTIME.md) |
| `release/v0.3.0/QUICKSTART.md` | [`docs/how_to_run.md`](../docs/how_to_run.md) và [`docs/runbooks/isolated_stack.md`](../docs/runbooks/isolated_stack.md) |
| `release/v0.3.0/SERVICES.md` | [`docs/services.md`](../docs/services.md) |
| `release/v0.3.0/P0-04.md`, `P0-04-FOLLOWUP.md` | [`INTEGRATION.md`](v0.3.0/INTEGRATION.md), [`INTEGRATION_FOLLOWUP.md`](v0.3.0/INTEGRATION_FOLLOWUP.md) |
| `release/v0.4.0/P1-A.md` | [`MONITORING.md`](v0.4.0/MONITORING.md) |
| `release/v0.5.0/P1-B.md` | [`STREAMING.md`](v0.5.0/STREAMING.md) |
| `release/v0.6.0/P2-A.md` | [`DATA_QUALITY.md`](v0.6.0/DATA_QUALITY.md) |
| `release/v0.8.0/P2-C.md` | [`BENCHMARK.md`](v0.8.0/BENCHMARK.md) |

**Công cụ và kiểm thử**

| Tên cũ | Tên mới |
|---|---|
| `tools/acceptance/p6.py` | `tools/acceptance/isolated_stack.py` |
| `tools/acceptance/p0_cdc.py` | `tools/acceptance/check_cdc_publications.py` |
| `tools/acceptance/p0_duplicate.py` | `tools/acceptance/check_cdc_duplicates.py` |
| `tools/acceptance/p0_payments.py` | `tools/acceptance/check_payments.py` |
| `tools/acceptance/p0_scheduler.py` | `tools/acceptance/check_scheduler.py` |
| `tools/acceptance/v1.py` | `tools/acceptance/check_daily_totals.py` |
| `tools/acceptance/v1_states.py` | `tools/acceptance/check_api_failures.py` |
| `tests/p4_scd2_integration.py` | `tests/spark_scd2_integration.py` |
| `tests/p4_spark_regressions.py` | `tests/spark_iceberg_regressions.py` |
| `tests/p7_payment.json` | `tests/cdc_payment_event.json` |
| `docker/streaming/p8.json` | `docker/streaming/consumer.json` |
| `frontend/tests/d1-contracts.test.ts` | `frontend/tests/saved-filters.test.ts` |
| `frontend/tests/e2e/d1-dashboard.spec.ts` | `frontend/tests/e2e/saved-filters.spec.ts` |
| `frontend/tests/e2e/v1-states.spec.ts` | `frontend/tests/e2e/incomplete-data.spec.ts` |
| `frontend/tests/d1-live.mjs` | `frontend/tests/filters-freshness-live.mjs` |
| `frontend/tests/p0-acceptance-live.mjs` | `frontend/tests/batch-cdc-live.mjs` |
| `frontend/tests/p10-live.mjs` | `frontend/tests/realtime-live.mjs` |
| `frontend/tests/p10-auto-refresh-live.mjs` | `frontend/tests/realtime-auto-refresh-live.mjs` |
| `frontend/tests/p10-charts-live.mjs` | `frontend/tests/realtime-charts-live.mjs` |
| `frontend/tests/p10-charts-refresh-live.mjs` | `frontend/tests/realtime-charts-refresh-live.mjs` |

**Bằng chứng**

| Vị trí cũ | Vị trí mới |
|---|---|
| `tools/cdc/evidence/acceptance-2026-12-13.json` | [`v0.2.0/evidence/cdc/source-2026-12-13.json`](v0.2.0/evidence/cdc/source-2026-12-13.json) |
| `tools/cdc/evidence/p8-acceptance-2026-12-13.json` | [`v0.2.0/evidence/cdc/iceberg-sink-2026-12-13.json`](v0.2.0/evidence/cdc/iceberg-sink-2026-12-13.json) |
| `tools/cdc/evidence/p10-20261216/` | [`v0.3.0/evidence/realtime-20261216/`](v0.3.0/evidence/realtime-20261216) |
| `frontend/evidence/d1.json` | [`v0.3.0/evidence/dashboard.json`](v0.3.0/evidence/dashboard.json) |

Bằng chứng của Insights vẫn ở [`tools/insights/evidence/`](../tools/insights/evidence), vì công cụ kiểm tra đọc thẳng từ đó.
