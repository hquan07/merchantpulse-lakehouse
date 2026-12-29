"""Giao thức HTTP của Trino, dùng chung cho dashboard, kiểm chất lượng, ML và CDC. Chỉ dùng thư viện chuẩn.

Module này chỉ gửi câu lệnh và lật trang. Ai được chạy câu lệnh gì, giới hạn bao nhiêu dòng, đổi lỗi thành thông báo
nào là việc của nơi gọi.
"""
from __future__ import annotations

import json
import re
import time
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit, urlunsplit
from urllib.request import Request, urlopen

QUERY_ID = re.compile(r"[0-9]{8}_[0-9]{6}_[0-9]+_[a-z0-9]+")
# Trino báo tạm thời chưa trả được trang; hỏi lại cùng địa chỉ là an toàn
RETRY_STATUS = (502, 503, 504)


class TrinoError(RuntimeError):
    """Trino từ chối câu lệnh. `name` là mã lỗi; thông điệp có thể chứa giá trị dữ liệu nên cân nhắc trước khi in."""

    def __init__(self, name: str, message: str):
        super().__init__(message)
        self.name = name


class Statement:
    """Một câu lệnh đang chạy. `query_id` có giá trị ngay khi Trino nhận câu lệnh, kể cả khi sau đó lỗi."""

    def __init__(self, url: str, sql: str, headers: dict[str, str], *, timeout: float | None = None,
                 request_timeout: float = 10, retries: int = 0, max_bytes: int | None = None):
        self.url, self.sql, self.headers = url.rstrip("/"), sql, headers
        self.request_timeout, self.retries, self.max_bytes = request_timeout, retries, max_bytes
        self.deadline = None if timeout is None else time.monotonic() + timeout
        self.query_id: str | None = None

    def pages(self):
        """Trả lần lượt từng trang JSON. Dừng giữa chừng thì hủy câu lệnh để Trino không giữ bộ nhớ.

        Nơi gọi có thể thoát sớm nên bọc bằng `contextlib.closing` để việc hủy diễn ra ngay.
        """
        request = Request(self.url + "/v1/statement", data=self.sql.encode(), headers=self.headers, method="POST")
        size, running = 0, None
        try:
            while True:
                raw = self._read(request, size)
                size += len(raw)
                body = json.loads(raw)
                if isinstance(body.get("id"), str) and QUERY_ID.fullmatch(body["id"]):
                    self.query_id = body["id"]
                if "error" in body:
                    running = None  # Trino đã tự dừng câu lệnh
                    error = body["error"]
                    raise TrinoError(error.get("errorName", "TRINO_ERROR"), error.get("message", "Trino error"))
                running = self._continuation(body.get("nextUri"))
                yield body
                if not running:
                    return
                request = Request(running, headers=self.headers)
        finally:
            if running:
                self._cancel(running)

    def _read(self, request: Request, size: int) -> bytes:
        for attempt in range(self.retries + 1):
            try:
                with urlopen(request, timeout=self._remaining()) as response:
                    if self.max_bytes is None:
                        return response.read()
                    raw = response.read(self.max_bytes - size + 1)
                if size + len(raw) > self.max_bytes:
                    raise ValueError("Trino response exceeds the byte budget")
                return raw
            except (URLError, TimeoutError, ConnectionError) as exc:
                # Chỉ lặp lại GET: gửi lại POST là chạy câu lệnh lần thứ hai
                refused = isinstance(exc, HTTPError) and exc.code not in RETRY_STATUS
                if request.get_method() != "GET" or refused or attempt == self.retries:
                    raise
                time.sleep(2**attempt)
        raise AssertionError("unreachable")

    def _remaining(self) -> float:
        if self.deadline is None:
            return self.request_timeout
        left = self.deadline - time.monotonic()
        if left <= 0:
            raise TimeoutError("Trino query timed out")
        return min(self.request_timeout, max(0.1, left))

    def _continuation(self, uri: str | None) -> str | None:
        """Trino trong Docker trả tên máy nội bộ, nên chỉ lấy đường dẫn và giữ nguyên máy chủ đã cấu hình."""
        if not uri:
            return None
        part, origin = urlsplit(uri), urlsplit(self.url)
        if not part.path.startswith("/v1/statement/"):
            raise TrinoError("INVALID_CONTINUATION", "Unexpected Trino continuation")
        return urlunsplit((origin.scheme, origin.netloc, part.path, part.query, ""))

    def _cancel(self, uri: str) -> None:
        try:
            urlopen(Request(uri, headers=self.headers, method="DELETE"), timeout=2).close()
        except OSError:
            pass  # URLError và TimeoutError đều là OSError; câu lệnh sẽ tự hết hạn phía Trino


def run_time(seconds: int) -> dict[str, str]:
    """Header giới hạn thời gian chạy phía Trino."""
    return {"X-Trino-Session": f"query_max_run_time={seconds}s"}
