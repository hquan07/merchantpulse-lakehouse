#!/bin/bash
# Tài khoản Postgres riêng cho từng dịch vụ. Service postgres-accounts chạy file này mỗi lần `up`, nên database tạo từ
# bản cũ cũng được nâng cấp. Chỉ đổi quyền và chủ sở hữu, không đổi dữ liệu.
set -euo pipefail

owner_sql='
\getenv db TARGET_DB
\getenv role TARGET_ROLE
\getenv password TARGET_PASSWORD
SELECT format($$CREATE ROLE %I$$, :'"'role'"') WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = :'"'role'"') \gexec
ALTER ROLE :"role" WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD :'"'password'"';
ALTER DATABASE :"db" OWNER TO :"role";
REVOKE CONNECT, TEMPORARY ON DATABASE :"db" FROM PUBLIC;
ALTER SCHEMA public OWNER TO :"role";
-- Bảng do superuser tạo từ bản cũ. Sequence của cột serial đi theo bảng nên bỏ qua.
SELECT format($$ALTER TABLE %s OWNER TO %I$$, c.oid::regclass, :'"'role'"')
FROM pg_class c
WHERE c.relnamespace = $$public$$::regnamespace AND c.relkind IN ($$r$$, $$p$$, $$v$$, $$m$$, $$S$$)
  AND pg_get_userbyid(c.relowner) <> :'"'role'"'
  AND NOT EXISTS (SELECT 1 FROM pg_depend d WHERE d.objid = c.oid AND d.deptype IN ($$a$$, $$i$$) AND c.relkind = $$S$$)
\gexec
SELECT format($$ALTER TYPE %s OWNER TO %I$$, t.oid::regtype, :'"'role'"')
FROM pg_type t
WHERE t.typnamespace = $$public$$::regnamespace AND t.typtype = $$e$$ AND pg_get_userbyid(t.typowner) <> :'"'role'"'
\gexec
'

infra() { PGPASSWORD="$POSTGRES_PASSWORD" psql -qX -v ON_ERROR_STOP=1 -h postgres -U "$POSTGRES_USER" "$@"; }

TARGET_DB="$AIRFLOW_DB" TARGET_ROLE="$AIRFLOW_DB_USER" TARGET_PASSWORD="$AIRFLOW_DB_PASSWORD" \
  infra -d "$AIRFLOW_DB" <<< "$owner_sql"
TARGET_DB="$ICEBERG_DB" TARGET_ROLE="$ICEBERG_DB_USER" TARGET_PASSWORD="$ICEBERG_DB_PASSWORD" \
  infra -d "$ICEBERG_DB" <<< "$owner_sql"
infra -d "$OPS_PG_DB" -v ops_user="$OPS_PG_USER" -v ops_db="$OPS_PG_DB" <<'SQL'
\i /ddl/ops/10_ops.sql
REVOKE CONNECT, TEMPORARY ON DATABASE :"ops_db" FROM PUBLIC;
GRANT CONNECT ON DATABASE :"ops_db" TO :"ops_user";
SQL

# Nguồn core: ETL chỉ đọc; CORE_USER chỉ còn dùng để giả lập nguồn
PGPASSWORD="$CORE_PASSWORD" psql -qX -v ON_ERROR_STOP=1 -h postgres-core -U "$CORE_USER" -d "$CORE_DB" <<'SQL'
\getenv role CORE_READER_USER
\getenv password CORE_READER_PASSWORD
SELECT format('CREATE ROLE %I', :'role') WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = :'role') \gexec
ALTER ROLE :"role" WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD :'password';
ALTER ROLE :"role" SET default_transaction_read_only = on;
GRANT USAGE ON SCHEMA core TO :"role";
GRANT SELECT ON ALL TABLES IN SCHEMA core TO :"role";
ALTER DEFAULT PRIVILEGES IN SCHEMA core GRANT SELECT ON TABLES TO :"role";
SQL
echo "Tài khoản dịch vụ Postgres sẵn sàng"
