-- =============================================================================
-- Schema ops: bảng cờ ETL. Chạy bởi 00_bootstrap.sh (biến psql :ops_user).
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS ops;

-- grain: 1 dòng / lần ghi cờ. INSERT-only: giữ lịch sử chạy lại; sensor đọc cờ MỚI NHẤT.
CREATE TABLE IF NOT EXISTS ops.flag_job_etl (
    id           BIGSERIAL   PRIMARY KEY,
    job_name     TEXT        NOT NULL,          -- dag_id | history_load | seed_history | source_simulate
    schema_name  TEXT        NOT NULL,          -- bronze | silver | gold | source (cờ của hệ thống nguồn)
    table_name   TEXT        NOT NULL,
    cob_dt       DATE        NOT NULL,
    status       CHAR(1)     NOT NULL CHECK (status IN ('R', 'S', 'F')),
    run_id       TEXT        NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
-- Database tạo trước khi có cờ F: nới ràng buộc cũ (chạy lại được, không đổi dữ liệu)
ALTER TABLE ops.flag_job_etl DROP CONSTRAINT IF EXISTS flag_job_etl_status_check;
ALTER TABLE ops.flag_job_etl ADD CONSTRAINT flag_job_etl_status_check CHECK (status IN ('R', 'S', 'F'));
CREATE INDEX IF NOT EXISTS ix_flag_lookup ON ops.flag_job_etl (schema_name, table_name, cob_dt, id DESC);

-- grain: 1 dòng / lần ghi mốc. INSERT-only. Snapshot của silver.fact_payment_txn đã được đưa vào Gold:
-- R = bắt đầu tính lại `days`, S = đã xong. R không có S theo sau thì lần chạy kế tiếp làm lại các ngày đó.
CREATE TABLE IF NOT EXISTS ops.gold_sync (
    id           BIGSERIAL   PRIMARY KEY,
    run_id       TEXT        NOT NULL,
    snapshot_id  BIGINT      NOT NULL,
    days         DATE[]      NOT NULL,
    status       CHAR(1)     NOT NULL CHECK (status IN ('R', 'S')),
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

GRANT USAGE ON SCHEMA ops TO :ops_user;
GRANT SELECT, INSERT ON ALL TABLES IN SCHEMA ops TO :ops_user;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA ops TO :ops_user;
