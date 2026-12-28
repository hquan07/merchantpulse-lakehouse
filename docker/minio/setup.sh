#!/bin/sh
# Tạo bucket và tài khoản MinIO riêng cho từng dịch vụ. Chạy lại được; mật khẩu lấy từ biến môi trường.
set -eu

attempt=0
until mc alias set local http://minio:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null; do
  attempt=$((attempt + 1))
  [ "$attempt" -lt 10 ] || exit 1
  sleep 2
done
mc mb --ignore-existing "local/$WAREHOUSE" "local/$LANDING"

# Đọc và ghi cả warehouse: Iceberg xóa file cũ khi bảo trì bảng
warehouse='{"Effect":"Allow","Action":["s3:GetBucketLocation","s3:ListBucket","s3:ListBucketMultipartUploads"],"Resource":["arn:aws:s3:::'$WAREHOUSE'"]},
{"Effect":"Allow","Action":["s3:GetObject","s3:PutObject","s3:DeleteObject","s3:AbortMultipartUpload","s3:ListMultipartUploadParts"],"Resource":["arn:aws:s3:::'$WAREHOUSE'/*"]}'
# Landing là bất biến: ETL được thêm và đọc file, không được xóa
landing='{"Effect":"Allow","Action":["s3:GetBucketLocation","s3:ListBucket"],"Resource":["arn:aws:s3:::'$LANDING'"]},
{"Effect":"Allow","Action":["s3:GetObject","s3:PutObject"],"Resource":["arn:aws:s3:::'$LANDING'/*"]}'

account() { # tên policy, user, mật khẩu, các statement
  printf '{"Version":"2012-10-17","Statement":[%s]}' "$4" > "/tmp/$1.json"
  mc admin user add local "$2" "$3" >/dev/null
  mc admin policy create local "$1" "/tmp/$1.json" >/dev/null
  # attach báo lỗi khi policy đã gắn từ lần chạy trước, nên kiểm tra kết quả thay vì mã thoát
  mc admin policy attach local "$1" --user "$2" >/dev/null 2>&1 || true
  case "$(mc admin user info local "$2" --json)" in
    *"\"$1\""*) echo "Tài khoản $1 sẵn sàng" ;;
    *) echo "Không gắn được quyền $1" >&2; exit 1 ;;
  esac
}
account mp-etl "$MINIO_ETL_USER" "$MINIO_ETL_PASSWORD" "$warehouse,$landing"
account mp-catalog "$MINIO_CATALOG_USER" "$MINIO_CATALOG_PASSWORD" "$warehouse"
account mp-trino "$MINIO_TRINO_USER" "$MINIO_TRINO_PASSWORD" "$warehouse"
