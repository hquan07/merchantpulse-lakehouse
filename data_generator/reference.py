"""Dữ liệu danh mục tĩnh dùng chung cho generator core, Oracle và SFTP.

Một nơi duy nhất để mã tỉnh, chi nhánh, MCC khớp nhau giữa Postgres core và Oracle:
`core.store.province_code` phải tồn tại trong `REGION.region_code`, `district_code` trong `DISTRICT`,
`branch_code` trong `BRANCH`.
"""
from __future__ import annotations

# (region_code, region_name, area) — mỗi region là một tỉnh/thành
REGIONS: list[tuple[str, str, str]] = [
    ("HN", "Hà Nội", "NORTH"),
    ("HP", "Hải Phòng", "NORTH"),
    ("QN", "Quảng Ninh", "NORTH"),
    ("BN", "Bắc Ninh", "NORTH"),
    ("TH", "Thanh Hóa", "CENTRAL"),
    ("DN", "Đà Nẵng", "CENTRAL"),
    ("KH", "Khánh Hòa", "CENTRAL"),
    ("LD", "Lâm Đồng", "CENTRAL"),
    ("HCM", "TP. Hồ Chí Minh", "SOUTH"),
    ("BD", "Bình Dương", "SOUTH"),
    ("DNA", "Đồng Nai", "SOUTH"),
    ("CT", "Cần Thơ", "SOUTH"),
]

# Mỗi tỉnh có 2 chi nhánh: (branch_code, branch_name, region_code)
BRANCHES: list[tuple[str, str, str]] = [
    (f"{region}{i:02d}", f"Chi nhánh {name} {i}", region)
    for region, name, _ in REGIONS
    for i in (1, 2)
]

# (mcc_code, mcc_name, mcc_group, hệ số doanh thu cửa hàng, giá trị TB mỗi giao dịch VND)
MCCS: list[tuple[str, str, str, float, int]] = [
    ("5411", "Cửa hàng tạp hóa/siêu thị", "RETAIL", 1.3, 120_000),
    ("5812", "Nhà hàng", "FNB", 1.2, 250_000),
    ("5814", "Đồ ăn nhanh", "FNB", 1.6, 70_000),
    ("5651", "Quần áo", "RETAIL", 0.7, 450_000),
    ("5732", "Điện máy", "RETAIL", 0.3, 3_500_000),
    ("5912", "Nhà thuốc", "HEALTH", 1.0, 180_000),
    ("5541", "Trạm xăng", "AUTO", 1.4, 400_000),
    ("7230", "Làm đẹp/Spa", "SERVICE", 0.6, 600_000),
    ("5311", "Bách hóa", "RETAIL", 0.9, 350_000),
    ("5999", "Bán lẻ khác", "RETAIL", 0.8, 200_000),
    ("4121", "Taxi/Vận chuyển", "TRANSPORT", 1.5, 90_000),
    ("5942", "Sách/Văn phòng phẩm", "RETAIL", 0.6, 130_000),
]

PRODUCT_CODES = ("WORKING_CAPITAL_LOAN", "SAVINGS", "POS_TERMINAL")

DISTRICTS_PER_PROVINCE = 8

# (district_code, district_name, region_code) — D11; mã khớp core.store.district_code
DISTRICTS: list[tuple[str, str, str]] = [
    (f"{region}-D{i}", f"Quận {i} - {name}", region)
    for region, name, _ in REGIONS
    for i in range(1, DISTRICTS_PER_PROVINCE + 1)
]

_LAST = ["Nguyễn", "Trần", "Lê", "Phạm", "Hoàng", "Vũ", "Đặng", "Bùi", "Đỗ", "Ngô"]
_MID = ["Văn", "Thị", "Minh", "Quốc", "Hữu", "Ngọc", "Thanh", "Đức"]
_FIRST = ["An", "Bình", "Cường", "Dũng", "Hà", "Hải", "Hùng", "Lan", "Linh", "Nam",
          "Phong", "Quân", "Sơn", "Thảo", "Trang", "Tuấn", "Vân", "Yến"]
_SHOP_KIND = ["Tạp hóa", "Quán", "Cửa hàng", "Siêu thị mini", "Nhà hàng", "Cà phê", "Shop"]
_SHOP_NAME = ["Hoa Mai", "Bình Minh", "Phương Nam", "Sao Việt", "Hương Quê", "Thành Công",
              "An Khang", "Hồng Phúc", "Tân Tiến", "Kim Long", "Ngọc Lan", "Thuận Phát"]
_STREETS = ["Lê Lợi", "Nguyễn Huệ", "Trần Hưng Đạo", "Hai Bà Trưng", "Lý Thường Kiệt",
            "Phan Chu Trinh", "Điện Biên Phủ", "Võ Văn Tần"]

REGION_CODES = [r[0] for r in REGIONS]
BRANCHES_BY_REGION: dict[str, list[str]] = {}
for _code, _name, _region in BRANCHES:
    BRANCHES_BY_REGION.setdefault(_region, []).append(_code)

MCC_BY_CODE = {m[0]: m for m in MCCS}


def person_name(rng) -> str:
    return f"{rng.choice(_LAST)} {rng.choice(_MID)} {rng.choice(_FIRST)}"


def shop_name(rng) -> str:
    return f"{rng.choice(_SHOP_KIND)} {rng.choice(_SHOP_NAME)}"


def street_address(rng, district_code: str) -> str:
    return f"{rng.randint(1, 300)} {rng.choice(_STREETS)}, {district_code}"
