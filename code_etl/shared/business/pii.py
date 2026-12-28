"""PII (D5): hàm mask/hash — MỘT nơi duy nhất. SQL Gold chỉ được select cột qua macro này.

Macro trả về *biểu thức Spark SQL* (chuỗi), được `sql_renderer` thay vào `{{ mask_name(owner_name) }}`.
Salt chỉ nằm trong closure của UDF pii_owner_key; không nội suy vào SQL hoặc Catalyst plan.
"""

from __future__ import annotations

import os

# SĐT di động VN dạng 0xxxxxxxxx hoặc +84/84xxxxxxxxx; unit test dùng để chứng minh đầu ra mask không còn SĐT
# Không dùng backslash: Spark SQL tự bỏ escape trong chuỗi literal, `\+` thành `+` và regex lỗi.
PHONE_REGEX = "([+]?84|0)[0-9]{9}"


def mask_name(col: str) -> str:
    """Giữ từ đầu, các từ sau chỉ giữ chữ cái đầu + '**'."""
    return (
        f"CASE WHEN {col} IS NULL THEN NULL WHEN size(split(trim({col}), ' ')) = 1 "
        f"THEN concat(substr({col}, 1, 1), '**') ELSE concat_ws(' ', split({col}, ' ')[0], "
        f"array_join(transform(slice(split({col}, ' '), 2, 20), x -> concat(substr(x, 1, 1), '**')), ' ')) END"
    )


def mask_phone(col: str) -> str:
    """091****678: giữ 3 số đầu và 3 số cuối."""
    return f"concat(substr({col}, 1, 3), '****', substr({col}, -3))"


def owner_key(col: str) -> str:
    """Khóa ẩn danh ổn định để join/đếm: sha2(SĐT chuẩn hóa || salt)."""
    if not os.environ.get("PII_HASH_SALT"):
        raise RuntimeError("Thiếu biến môi trường PII_HASH_SALT — không được hash PII không salt")
    return f"pii_owner_key({col})"


MACROS = {"mask_name": mask_name, "mask_phone": mask_phone, "owner_key": owner_key}


def register_owner_key(spark):
    import hashlib
    import re

    from pyspark.sql.types import StringType

    salt = os.environ.get("PII_HASH_SALT")
    if not salt:
        return  # Non-PII jobs do not require a salt; owner_key() refuses a missing salt.

    def hash_phone(phone):
        if phone is None:
            return None
        digits = re.sub("[^0-9]", "", phone)
        if digits.startswith("84"):
            digits = "0" + digits[2:]
        return hashlib.sha256((digits + salt).encode()).hexdigest()

    spark.udf.register("pii_owner_key", hash_phone, StringType())
