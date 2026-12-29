"""Khoảng lịch sử đã sinh sẵn ở nguồn. data_generator/config.yml là nơi duy nhất khai ngày cắt."""
from __future__ import annotations

from datetime import date
from pathlib import Path

import yaml

CONFIG = Path(__file__).resolve().parents[3] / "data_generator/config.yml"


def seed_cutoff() -> date:
    """Ngày cuối của lịch sử đã seed (D22); ngày sau đó chỉ có khi mô phỏng thêm."""
    return date.fromisoformat(yaml.safe_load(CONFIG.read_text(encoding="utf-8"))["cutoff_date"])
