"""PII (D5): hàm mask/hash — MỘT nơi duy nhất. SQL Gold chỉ được select cột qua macro này.

Macro trả về *biểu thức Spark SQL* (chuỗi), được `sql_renderer` thay vào `{{ mask_name(owner_name) }}`.
Salt không bao giờ nằm trong chuỗi SQL: dùng `${env:PII_HASH_SALT}` để Spark đọc biến môi trường
của driver lúc parse, nên salt không xuất hiện trong YAML, log hay tab SQL của Spark UI.
"""
from __future__ import annotations

import os

# SĐT di động VN dạng 0xxxxxxxxx hoặc +84/84xxxxxxxxx; unit test dùng để chứng minh đầu ra mask không còn SĐT
# Không dùng backslash: Spark SQL tự bỏ escape trong chuỗi literal, `\+` thành `+` và regex lỗi.
PHONE_REGEX = "([+]?84|0)[0-9]{9}"


def mask_name(col: str) -> str:
    """Giữ từ đầu, các từ sau chỉ giữ chữ cái đầu + '**'."""
    return (
        f"concat_ws(' ', split({col}, ' ')[0], "
        f"array_join(transform(slice(split({col}, ' '), 2, 20), x -> concat(substr(x, 1, 1), '**')), ' '))"
    )


def mask_phone(col: str) -> str:
    """091****678: giữ 3 số đầu và 3 số cuối."""
    return f"concat(substr({col}, 1, 3), '****', substr({col}, -3))"


def owner_key(col: str) -> str:
    """Khóa ẩn danh ổn định để join/đếm: sha2(SĐT chuẩn hóa || salt)."""
    if not os.environ.get("PII_HASH_SALT"):
        raise RuntimeError("Thiếu biến môi trường PII_HASH_SALT — không được hash PII không salt")
    return f"sha2(concat(regexp_replace({col}, '[^0-9]', ''), '${{env:PII_HASH_SALT}}'), 256)"


MACROS = {"mask_name": mask_name, "mask_phone": mask_phone, "owner_key": owner_key}
