"""Danh sách bảng theo file YAML của job. Chỉ dùng thư viện chuẩn.

Container giám sát không có PyYAML nhưng vẫn cần biết có những bảng Gold nào. yaml_loader bảo đảm tên file YAML của
Gold đúng bằng tên bảng, nên thêm bảng là thêm YAML, không phải sửa danh sách ở nơi khác.
"""
from __future__ import annotations

from pathlib import Path

# Thư mục code_etl/: đường dẫn YAML tương đối (vd "silver/dim/dim_store.yml") tính từ đây
CODE_ROOT = Path(__file__).resolve().parents[2]


def gold_tables() -> tuple[str, ...]:
    """Tên mọi bảng Gold, theo thứ tự chữ cái."""
    tables = tuple(sorted(path.stem for path in (CODE_ROOT / "gold").rglob("*.yml")))
    if not tables:
        raise FileNotFoundError(f"Không thấy YAML nào dưới {CODE_ROOT / 'gold'}")
    return tables
