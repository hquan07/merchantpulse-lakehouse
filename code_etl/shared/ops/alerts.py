"""Gửi cảnh báo vận hành: luôn ghi log có cấu trúc, và gửi webhook chat nếu có MP_ALERT_WEBHOOK_URL.

Webhook nhận JSON {"text": ...} (Slack, Mattermost, Google Chat...). Gửi lỗi không bao giờ làm hỏng task đang báo lỗi,
và URL webhook là bí mật nên không được ghi ra log.
"""
from __future__ import annotations

import json
import os
import urllib.request

from code_etl.shared.utils.logger import event, get_logger

log = get_logger("alerts")


def send_alert(title: str, **fields) -> bool:
    """Trả True khi webhook đã nhận. Chỉ truyền thông tin vận hành, không truyền dữ liệu nghiệp vụ hay secret."""
    event(log, "airflow", "alert", title=title, **fields)
    url = os.environ.get("MP_ALERT_WEBHOOK_URL")
    if not url:
        log.warning("MP_ALERT_WEBHOOK_URL chưa cấu hình: cảnh báo chỉ nằm trong log")
        return False
    lines = [f"[MerchantPulse] {title}", *(f"{key}: {value}" for key, value in fields.items() if value is not None)]
    try:
        request = urllib.request.Request(
            url, data=json.dumps({"text": "\n".join(lines)}).encode(), headers={"Content-Type": "application/json"}
        )
        with urllib.request.urlopen(request, timeout=10):
            return True
    except Exception as exc:
        log.error("Không gửi được cảnh báo tới webhook: %s", type(exc).__name__)
        return False
