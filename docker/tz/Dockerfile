# Thêm tzdata cho image không kèm sẵn (minio, sftp, trino) để biến TZ có hiệu lực.
# Chỉ chép thư mục zoneinfo, giữ nguyên user và entrypoint của image gốc.
ARG BASE_IMAGE

FROM python:3.11-slim AS tzdata

FROM ${BASE_IMAGE}
COPY --from=tzdata /usr/share/zoneinfo /usr/share/zoneinfo
