# Thêm tzdata cho image không kèm sẵn (minio, sftp, trino) để biến TZ có hiệu lực.
# Chỉ chép thư mục zoneinfo, giữ nguyên user và entrypoint của image gốc.
ARG BASE_IMAGE

FROM python:3.11-slim@sha256:7032841967d07aa3353905945dc186901c89b6b319c61425f4439f677a4a8a34 AS tzdata

FROM ${BASE_IMAGE}
COPY --from=tzdata /usr/share/zoneinfo /usr/share/zoneinfo
