"""Nạp và kiểm tra YAML job (đặc tả: CLAUDE.md §8.1), sắp thứ tự theo `source.tables`.

Không import pyspark: Airflow cũng dùng module này lúc parse DAG.
Khóa lạ bị từ chối vì một khóa gõ sai (vd `sorce:`) sẽ bị bỏ qua lặng lẽ.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import yaml

from code_etl.shared.utils.job_files import CODE_ROOT

LAYERS = ("bronze", "silver", "gold")

# Khóa cấp 1 được phép trong YAML
_TOP_KEYS = {"job", "source", "target", "load", "business_key", "scd", "params", "sql"}
# Khóa con được phép trong từng mục (mục `params` tự do: mỗi job tự đặt biến riêng)
_SECTION_KEYS = {
    "job": {"name", "type", "description"},
    "source": {
        "late_arrivals",
        "date_offsets",
        "tables",
        "system",
        "jdbc_partition",
        "path",
        "source_code",
        "sum_column",
        "columns",
    },
    "target": {"overwrite_scope", "catalog", "schema", "table", "grain", "unique_key", "merge_keys"},
    "load": {"strategy"},
    "scd": {"tracked_columns", "untracked_columns", "overwrite_columns", "first_effective_from_column", "bronze_table"},
}
# Khóa bắt buộc theo loại job, viết dạng "mục.khóa" hoặc "mục"
_REQUIRED = {
    "ingestion_jdbc": ("source.system", "load.strategy", "sql"),
    "ingestion_file": ("source.path", "source.source_code", "source.columns", "load.strategy", "business_key"),
    "scd_type1": ("business_key", "sql"),
    # scd.first_effective_from_column tùy chọn: không khai thì version đầu bắt đầu từ HISTORY_START_DATE
    "scd_type2": ("business_key", "scd.tracked_columns", "scd.bronze_table", "sql"),
    "fact_merge": ("target.merge_keys", "sql"),
    "fact_insert": ("sql", "target.overwrite_scope"),
    "gold_sql": ("sql", "target.overwrite_scope"),
}
# Giá trị load.strategy hợp lệ của job Bronze (chỉ Bronze có mục `load`)
_STRATEGIES = {
    "ingestion_jdbc": ("full_snapshot", "incremental"),
    "ingestion_file": ("file",),
}
# target.overwrite_scope hợp lệ, và phần tính theo ngày giao dịch (nhận được source.late_arrivals)
_EVENT_DAY_SCOPES = ("daily", "periods", "previous_day")
_SCOPES = (*_EVENT_DAY_SCOPES, "snapshot")


class ConfigError(ValueError):
    """YAML job sai đặc tả; thông báo luôn kèm tên file."""


@dataclass(frozen=True)
class JobSpec:
    """Một YAML job đã kiểm tra. Airflow chỉ dùng các trường đã tách sẵn; base job đọc thêm `raw`."""

    name: str  # job.name, = <schema>_<table>
    type: str  # job.type, chọn base job trong run_job.job_class
    description: str  # job.description gộp về một dòng (hiện ở mô tả DAG)
    schema: str  # target.schema: bronze | silver | gold
    table: str  # target.table
    source_tables: tuple[str, ...]  # source.tables: bảng lakehouse job đọc → sensor cờ, thứ tự chạy
    config: str  # đường dẫn tương đối so với code_etl, dùng cho --configs
    raw: dict  # toàn bộ YAML dạng dict

    @property
    def table_id(self) -> str:
        """<schema>.<table> — khóa của cờ ETL."""
        return f"{self.schema}.{self.table}"

    @property
    def grain_key(self) -> tuple[str, ...]:
        """Các cột xác định duy nhất một dòng của bảng đích.

        Bronze giữ mọi lần nạp nên thêm cob_dt; SCD2 giữ mọi version nên thêm effective_from.
        """
        key = _unique_key(self.raw)
        if self.schema == "bronze":
            return (*key, "cob_dt")
        return (*key, "effective_from") if self.type == "scd_type2" else key


def _resolve(path: str | Path) -> Path:
    """Đường dẫn tuyệt đối/tồn tại thì giữ nguyên; còn lại hiểu là tương đối so với code_etl/."""
    p = Path(path)
    if p.is_absolute() or p.exists():
        return p.resolve()
    return CODE_ROOT / p


def _get(raw: dict, dotted: str):
    """Lấy giá trị theo đường dẫn chấm: _get(raw, "scd.tracked_columns"); thiếu ở bất kỳ cấp nào → None."""
    node = raw
    for part in dotted.split("."):
        node = node.get(part) if isinstance(node, dict) else None
    return node


def _unique_key(raw: dict) -> tuple[str, ...]:
    """target.unique_key; không khai thì lấy business_key (dim, file) rồi tới merge_keys (fact)."""
    return tuple(_get(raw, "target.unique_key") or raw.get("business_key") or _get(raw, "target.merge_keys") or ())


def _check_known_keys(raw: dict, where: str) -> None:
    unknown = set(raw) - _TOP_KEYS
    if unknown:
        raise ConfigError(f"{where}: khóa lạ {sorted(unknown)}")
    for section, allowed in _SECTION_KEYS.items():
        extra = set(raw.get(section) or {}) - allowed
        if extra:
            raise ConfigError(f"{where}: khóa lạ trong {section}: {sorted(extra)}")


def _check_required(raw: dict, where: str) -> None:
    for key in ("job.name", "job.type", "job.description", "target.schema", "target.table", "target.grain"):
        if not _get(raw, key):
            raise ConfigError(f"{where}: thiếu khóa bắt buộc {key}")
    job_type = raw["job"]["type"]
    if job_type not in _REQUIRED:
        raise ConfigError(f"{where}: job.type không hỗ trợ: {job_type}")
    # Bronze đọc hệ thống ngoài nên không có phụ thuộc lakehouse để khai; Silver/Gold phải khai
    # (kể cả rỗng) để người đọc thấy phụ thuộc là chủ ý, không phải quên.
    if job_type not in _STRATEGIES and _get(raw, "source.tables") is None:
        raise ConfigError(f"{where}: job.type={job_type} cần khóa source.tables")
    for key in _REQUIRED[job_type]:
        if not _get(raw, key):
            raise ConfigError(f"{where}: job.type={job_type} cần khóa {key}")
    if not _unique_key(raw):
        raise ConfigError(f"{where}: cần target.unique_key (hoặc business_key, merge_keys) để kiểm trùng dòng")


def _check_load(raw: dict, where: str) -> None:
    job_type = raw["job"]["type"]
    if job_type in _STRATEGIES and raw["load"]["strategy"] not in _STRATEGIES[job_type]:
        raise ConfigError(f"{where}: load.strategy phải thuộc {_STRATEGIES[job_type]}")
    if job_type in ("gold_sql", "fact_insert") and raw["target"]["overwrite_scope"] not in _SCOPES:
        raise ConfigError(f"{where}: invalid overwrite_scope")


def _check_late_arrivals(raw: dict, where: str) -> None:
    late = raw.get("source", {}).get("late_arrivals")
    if late is None:
        return
    if raw["target"].get("overwrite_scope") not in _EVENT_DAY_SCOPES:
        raise ConfigError(f"{where}: source.late_arrivals cần overwrite_scope theo ngày giao dịch")
    if not {"table", "date"} <= set(late) <= {"table", "date", "where"}:
        raise ConfigError(f"{where}: source.late_arrivals cần table, date và tùy chọn where")
    if late["table"] not in raw["source"]["tables"]:
        raise ConfigError(f"{where}: source.late_arrivals.table phải có trong source.tables")


def _check_date_offsets(raw: dict, where: str) -> None:
    for table, offsets in raw.get("source", {}).get("date_offsets", {}).items():
        if (
            table not in raw["source"]["tables"]
            or not offsets
            or any(type(x) is not int or x > 0 for x in offsets)
            or len(offsets) != len(set(offsets))
        ):
            raise ConfigError(f"{where}: invalid source date offsets")


def _check_scd(raw: dict, where: str) -> None:
    scd = raw.get("scd") or {}
    if set(scd.get("overwrite_columns") or []) - set(scd.get("untracked_columns") or []):
        raise ConfigError(f"{where}: scd.overwrite_columns phải nằm trong untracked_columns")


def _check_names(raw: dict, where: str) -> None:
    schema, table, name = raw["target"]["schema"], raw["target"]["table"], raw["job"]["name"]
    if schema not in LAYERS:
        raise ConfigError(f"{where}: target.schema phải thuộc {LAYERS}")
    if name != f"{schema}_{table}":
        raise ConfigError(f"{where}: job.name phải là {schema}_{table}, đang là {name}")


def _validate(raw: dict, where: str) -> None:
    """Kiểm YAML theo đặc tả; sai ở đâu thì raise ConfigError kèm tên file (`where`)."""
    if not isinstance(raw, dict):
        raise ConfigError(f"{where}: nội dung YAML phải là một mapping")
    for check in (_check_known_keys, _check_required, _check_load, _check_late_arrivals, _check_scd,
                  _check_date_offsets, _check_names):
        check(raw, where)


def load_job_spec(path: str | Path) -> JobSpec:
    """Nạp và kiểm MỘT YAML."""
    p = _resolve(path)
    if not p.is_file():
        raise ConfigError(f"Không thấy file cấu hình: {path}")
    raw = yaml.safe_load(p.read_text(encoding="utf-8"))
    _validate(raw, str(path))
    config = p.relative_to(CODE_ROOT).as_posix() if p.is_relative_to(CODE_ROOT) else p.as_posix()
    if config.startswith("gold/") and p.stem != raw["target"]["table"]:
        raise ConfigError(f"{path}: tên file phải là tên bảng, vì gold_tables() liệt kê bảng theo tên file")
    return JobSpec(
        name=raw["job"]["name"],
        type=raw["job"]["type"],
        description=" ".join(raw["job"]["description"].split()),
        schema=raw["target"]["schema"],
        table=raw["target"]["table"],
        source_tables=tuple(_get(raw, "source.tables") or ()),
        config=config,
        raw=raw,
    )


def load_job_specs(configs: str) -> list[JobSpec]:
    """`configs`: danh sách cách nhau bằng dấu phẩy; mỗi phần là một YAML hoặc một thư mục."""
    specs: list[JobSpec] = []
    for item in (c.strip() for c in configs.split(",")):
        if not item:
            continue
        p = _resolve(item)
        files = sorted(p.rglob("*.yml")) if p.is_dir() else [p]
        if not files:
            raise ConfigError(f"Thư mục không có YAML: {item}")
        specs.extend(load_job_spec(f) for f in files)
    names = [s.name for s in specs]
    duplicated = sorted({n for n in names if names.count(n) > 1})
    if duplicated:
        raise ConfigError(f"job.name trùng: {duplicated}")
    return specs


def topo_sort(specs: list[JobSpec]) -> list[JobSpec]:
    """Sắp job sao cho job đứng sau mọi job tạo ra bảng nó đọc (chỉ xét các job nằm trong danh sách).

    Ví dụ --configs silver/fact: fact_payment_txn đọc dim_store; nếu dim_store cũng trong danh sách thì
    dim_store chạy trước. Bảng đọc mà không có job trong danh sách (vd Bronze) thì bỏ qua.
    Duyệt theo chiều sâu (DFS): state 1 = đang thăm, 2 = đã xếp; gặp lại job đang thăm nghĩa là có vòng.
    """
    owner = {s.table_id: s for s in specs}  # bảng → job ghi bảng đó
    done: list[JobSpec] = []
    state: dict[str, int] = {}

    def visit(spec: JobSpec) -> None:
        if state.get(spec.name) == 2:
            return
        if state.get(spec.name) == 1:
            raise ConfigError(f"Vòng phụ thuộc quanh job {spec.name}")
        state[spec.name] = 1
        for table_id in spec.source_tables:
            upstream = owner.get(table_id)
            if upstream is not None and upstream.name != spec.name:
                visit(upstream)
        state[spec.name] = 2
        done.append(spec)

    for spec in specs:
        visit(spec)
    return done
