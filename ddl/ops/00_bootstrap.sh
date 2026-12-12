#!/bin/bash
# Khởi tạo instance `postgres` (D3): database airflow, iceberg_catalog; schema ops trong db OPS_PG_DB.
# Compose mount vào docker-entrypoint-initdb.d, chỉ chạy khi volume rỗng. Mật khẩu lấy từ biến môi trường.
set -euo pipefail

psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" <<SQL
CREATE DATABASE ${AIRFLOW_DB};
CREATE DATABASE ${ICEBERG_DB};
CREATE ROLE ${OPS_PG_USER} LOGIN PASSWORD '${OPS_PG_PASSWORD}';
ALTER DATABASE ${AIRFLOW_DB} SET timezone TO '${TZ}';
ALTER DATABASE ${ICEBERG_DB} SET timezone TO '${TZ}';
ALTER DATABASE ${POSTGRES_DB} SET timezone TO '${TZ}';
SQL

# /ddl là thư mục ddl/ của repo, mount read-only.
psql -v ON_ERROR_STOP=1 -v ops_user="$OPS_PG_USER" -U "$POSTGRES_USER" -d "$POSTGRES_DB" -f /ddl/ops/10_ops.sql
