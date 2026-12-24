"""Kết nối SFTP tới Switch với khóa máy chủ đã ghim: khóa lạ thì dừng trước khi gửi mật khẩu."""
from __future__ import annotations

import os
from contextlib import contextmanager

PORT = 22


def pinned_key(host: str):
    """Khóa của `host` trong file SFTP_KNOWN_HOSTS (do service sftp công bố qua volume chỉ đọc)."""
    from paramiko.hostkeys import HostKeys

    keys = HostKeys(os.environ["SFTP_KNOWN_HOSTS"]).lookup(host)
    if not keys:
        raise RuntimeError(f"Chưa có khóa ghim cho máy chủ SFTP {host}")
    return next(iter(keys.values()))


@contextmanager
def connect():
    import paramiko

    host, port = os.environ["SFTP_HOST"], int(os.environ.get("SFTP_PORT") or PORT)
    key = pinned_key(host)
    transport = paramiko.Transport((host, port))
    try:
        # connect() so khóa trước khi xác thực và báo SSHException nếu khác
        transport.connect(hostkey=key, username=os.environ["SFTP_USER"], password=os.environ["SFTP_PASSWORD"])
        yield paramiko.SFTPClient.from_transport(transport)
    finally:
        transport.close()
