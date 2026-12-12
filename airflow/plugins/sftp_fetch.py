"""Tải file SFTP của một ngày về landing MinIO (bất biến), để Spark đọc từ landing chứ không từ SFTP.

Landing: s3://landing/sftp/<loại>/dt=<cob_dt>/<tên file>. Một file đã có ở landing thì không tải lại
(bất biến) — nhờ vậy chạy lại một ngày luôn thấy đúng bản đã nhận lần đầu, kể cả khi nguồn đổi.
Chưa có file ở SFTP: poll tới hết `timeout_s` rồi fail rõ ràng (task Airflow retry); không bao giờ
trả thành công khi thiếu file, để Bronze không ghi rỗng.
"""
from __future__ import annotations

import io
import os
import time
from datetime import date, timedelta

FILE_TYPES = ("pos_switch", "settlement")


def _s3():
    # khóa MinIO lấy từ AWS_* trong môi trường container (boto3 tự đọc)
    import boto3

    return boto3.client(
        "s3",
        endpoint_url=os.environ["MINIO_ENDPOINT"],
        region_name="us-east-1",
    )


def _exists(s3, bucket: str, key: str) -> bool:
    from botocore.exceptions import ClientError

    try:
        s3.head_object(Bucket=bucket, Key=key)
        return True
    except ClientError as exc:
        if exc.response["Error"]["Code"] in ("404", "NoSuchKey", "NotFound"):
            return False
        raise


def fetch_to_landing(cob_dt: str, timeout_s: int = 300, poll_s: int = 10) -> list[str]:
    """Trả danh sách key đã nằm ở landing; raise TimeoutError nếu thiếu file sau timeout_s."""
    import paramiko

    day = date.fromisoformat(cob_dt)
    compact = f"{day:%Y%m%d}"
    s3 = _s3()
    bucket = os.environ.get("MINIO_LANDING_BUCKET", "landing")
    done: list[str] = []
    pending = []
    for ftype in FILE_TYPES:
        key = f"sftp/{ftype}/dt={cob_dt}/{ftype}_{compact}.csv"
        if _exists(s3, bucket, key):
            done.append(key)
        else:
            pending.append(ftype)
    deadline = time.time() + timeout_s

    while pending:
        transport = paramiko.Transport((os.environ["SFTP_HOST"], 22))
        transport.connect(username=os.environ["SFTP_USER"], password=os.environ["SFTP_PASSWORD"])
        sftp = paramiko.SFTPClient.from_transport(transport)
        try:
            for ftype in list(pending):
                name = f"{ftype}_{compact}.csv"
                key = f"sftp/{ftype}/dt={cob_dt}/{name}"
                if _exists(s3, bucket, key):
                    done.append(key)
                    pending.remove(ftype)
                    continue
                try:
                    buf = io.BytesIO()
                    sftp.getfo(f"/upload/{name}", buf)
                except FileNotFoundError:
                    continue
                buf.seek(0)
                s3.put_object(Bucket=bucket, Key=key, Body=buf.getvalue())
                done.append(key)
                pending.remove(ftype)
        finally:
            sftp.close()
            transport.close()
        if pending:
            if time.time() >= deadline:
                raise TimeoutError(
                    f"Thiếu file SFTP cho cob_dt={cob_dt}: {[f'{t}_{compact}.csv' for t in pending]} "
                    f"(đã chờ {timeout_s}s)"
                )
            time.sleep(poll_s)
    return done


def fetch_range_to_landing(start_dt: str, end_dt: str, timeout_s: int = 60) -> int:
    """Tải file của mọi ngày trong [start_dt, end_dt] về landing (history load). Trả số key đã có ở landing.

    Mỗi ngày dùng lại `fetch_to_landing`: file đã ở landing thì bỏ qua, nên chạy lại cả dải chỉ tải phần còn thiếu.
    Thiếu file của bất kỳ ngày nào thì fail ngay, kèm tên ngày, không để Bronze nạp thiếu ngày.
    """
    first, last = date.fromisoformat(start_dt), date.fromisoformat(end_dt)
    total = 0
    for offset in range((last - first).days + 1):
        total += len(fetch_to_landing((first + timedelta(days=offset)).isoformat(), timeout_s=timeout_s))
    return total


if __name__ == "__main__":
    import sys

    print(fetch_to_landing(sys.argv[1], timeout_s=int(sys.argv[2]) if len(sys.argv) > 2 else 30))
