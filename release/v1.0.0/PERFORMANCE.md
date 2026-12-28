# Tối ưu pipeline hằng ngày

Đo ngày 25/12/2026 trên một máy Linux, stack Compose riêng, dữ liệu giả lập. So `main` (`d989694`) với nhánh `perf/silver-merge-spark-startup` (`9ee3ac8`).

**Kết quả: chạy lại trọn một ngày giảm từ 645 xuống 205 giây (−68%), số liệu của cả 29 bảng không đổi.**

## Cùng một ngày, cùng dữ liệu

Chạy lại ngày 11/12 theo thứ tự cũ → mới → mới → cũ. Nguồn của ngày đã có sẵn nên không tính thời gian giả lập nguồn.

| Lượt | Code | Cả DAG | Task Spark | Tổng thời gian Spark | Kiểm tra số liệu | Mã băm 29 bảng |
|---|---|---|---|---|---|---|
| 1 | cũ | 717 giây (*) | 29 | 631 giây | 82/82 | `4f0a18bbbbfdfc14` |
| 2 | **mới** | **205 giây** | **4** | **167 giây** | 82/82 | `4f0a18bbbbfdfc14` |
| 3 | **mới** | **204 giây** | **4** | **167 giây** | 82/82 | `4f0a18bbbbfdfc14` |
| 4 | cũ | 645 giây | 29 | 587 giây | 82/82 | `4f0a18bbbbfdfc14` |

(*) Lượt 1 có một task phải thử lại: Postgres vừa được khởi động lại trước khi đo nên kết nối cũ của Iceberg REST catalog bị hỏng. Vì vậy mốc so sánh là lượt 4, không có lần thử lại nào.

Mã băm là sha256 của mục `fingerprints` trong báo cáo `quality`: số dòng và checksum nội dung của từng bảng Bronze, Silver, Gold, bỏ ba cột ghi thời điểm và file nạp.

Một ngày **mới**, tính cả giả lập nguồn: trước đây 739–956 giây, trung bình 865 giây (bảy ngày 01/12 – 07/12); với code mới là 296 và 285 giây (09/12 và 10/12). Hai nhóm khác ngày nên chỉ để tham khảo.

## Đã đổi gì

1. **Khởi động Spark 4 lần thay vì 29 lần.** Mỗi lần khởi động mất khoảng 7 giây, nhiều hơn thời gian tính một bảng nhỏ. `daily_pipeline_dag` gom bảng thành bốn nhóm: Bronze, Silver, Gold, và nhóm phụ thuộc file Switch.
2. **MERGE vào Silver nêu rõ ngày cần đọc.** Iceberg loại được các ngày không liên quan ngay khi lập kế hoạch.

Phần lớn mức giảm đến từ mục 1. Mục 2 đo riêng, MERGE 12.000 dòng vào 334 ngày lịch sử (4.008.000 dòng): trung vị giảm từ 2,84 xuống 1,61 giây sau 3 lượt, bảng kết quả giống hệt. Tức là chỉ bớt khoảng 1 giây mỗi ngày; lợi ích chính là thời gian này không còn tăng theo độ dài lịch sử.

## Đánh đổi

- **Thử lại cả nhóm.** Một bảng lỗi thì mọi bảng trong nhóm được tính lại. Kết quả không đổi vì job ghi đè hoặc MERGE theo khóa. DAG lẻ của từng bảng vẫn còn.
- **Giao diện Airflow không còn một ô cho mỗi bảng.** Trạng thái từng bảng nằm ở `ops.flag_job_etl` và log của task.
- **File Switch thiếu vẫn không chặn doanh thu**, vì các bảng phụ thuộc nó nằm ở nhóm riêng.

## Chạy lại phép đo

```bash
# Cả ngày: trigger lại đúng ngày nguồn đang đứng, rồi so `fingerprints` trong artifacts/daily/<ngày>/<run>.json
docker compose -f docker/docker-compose.yml exec -T airflow-scheduler \
  airflow dags trigger daily_pipeline_dag -c '{"cob_dt":"2026-12-11"}'

# Riêng MERGE: catalog tạm trong container, không đụng dữ liệu; cần khoảng 4 GB RAM trong một phút
docker run --rm --memory 4g -v "$PWD:/opt/project:ro" merchant-spark:3.5.0-py311-v0.2.0 \
  /opt/spark/bin/spark-submit --master 'local[1]' --driver-memory 2g /opt/project/tools/benchmark/fact_merge.py
```

## Chưa kiểm chứng

- Máy khác, hoặc lúc máy đang bận: đây là một máy, mỗi loại hai lượt.
- Pipeline với đủ 334 ngày trong bảng thật; con số 334 ngày ở trên là bảng thử riêng cho MERGE.
