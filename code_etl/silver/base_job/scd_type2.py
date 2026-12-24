"""Silver SCD2: giữ lịch sử thuộc tính của dim bằng MỘT câu MERGE (độ hạt ngày, D12).

Mỗi version của một key có khoảng hiệu lực nửa mở [effective_from, effective_to):
    effective_from  ngày version bắt đầu có hiệu lực (tính cả ngày này)
    effective_to    ngày version hết hiệu lực (KHÔNG tính ngày này); version hiện hành = 9999-12-31
    is_current      true ở đúng một version của mỗi key
Fact join point-in-time: `txn_date >= effective_from AND txn_date < effective_to`.

Ví dụ S000001 đổi chi nhánh BR01 → BR07 ngày 2026-12-03:
    store_id  branch_code  effective_from  effective_to  is_current
    S000001   BR01         2024-05-10      2026-12-03    false       ← version cũ bị đóng
    S000001   BR07         2026-12-03      9999-12-31    true        ← version mới

Luồng một ngày (`_merge_one_day`):
    1. Chuẩn bị nguồn: chạy `sql` của YAML, thêm row_hash (băm các cột tracked).
    2. MERGE: so row_hash với version hiện hành của dim, rồi trong CÙNG một câu MERGE
         - key mới             → INSERT version đầu, effective_from = LEAST(ngày mở, cob_dt);
                                   nguồn không có ngày mở → LEAST(HISTORY_START_DATE = 2026-01-01, cob_dt)
         - key đổi cột tracked → UPDATE đóng version cũ (effective_to = cob_dt) + INSERT version mới
         - key chỉ đổi cột overwrite → UPDATE các cột đó trên version hiện hành, không sinh version
         - key không đổi       → không làm gì (nên chạy lại cùng ngày không sinh version)

Thêm một cột vào `tracked_columns` làm công thức row_hash đổi với MỌI dòng đã lưu. Vì vậy hash lưu khác chưa đủ để
coi là đổi: phải băm lại đúng các cột đang lưu và vẫn khác nguồn (xem `Scd2Columns.changed`).

Vì sao phải là MỘT câu MERGE: một câu = một commit Iceberg. Nếu tách "UPDATE đóng" và "INSERT mới" thành hai
lệnh, job chết giữa hai lệnh sẽ để lại key không có version hiện hành (hoặc có hai).

Forward-only: từ chối cob_dt < max(effective_from), vì chạy lùi ngày sẽ chèn version vào giữa lịch sử.
Muốn dựng lại lịch sử: `--rebuild` xóa dim rồi phát lại mọi ngày Bronze theo thứ tự tăng dần.
"""

from __future__ import annotations

import sys
from dataclasses import dataclass
from datetime import date

from pyspark.sql import DataFrame

from code_etl.shared.business import definitions
from code_etl.shared.spark.base_job import BaseJob, EmptySourceError
from code_etl.shared.spark.iceberg_utils import fq, row_hash_expr
from code_etl.shared.spark.quality import DataQualityError, require_unique

# Tên view tạm chứa nguồn đã chuẩn bị, và tên cột tạm mang "ngày bắt đầu của version đầu tiên"
SOURCE_VIEW = "scd2_src"
FIRST_EFFECTIVE_FROM = "_first_effective_from"


class ForwardOnlyError(Exception):
    """cob_dt cũ hơn version mới nhất của dim; chạy lùi ngày sẽ làm hỏng lịch sử SCD2."""


@dataclass(frozen=True)
class Scd2Columns:
    """Các nhóm cột của một dim SCD2, đọc từ YAML.

    keys:      business_key, vd [store_id]
    tracked:   cột đổi thì mở version mới, vd [address, branch_code, ...]
    untracked: cột chỉ cập nhật theo version mới, đổi riêng nó thì không mở version, vd [open_date]
    overwrite: tập con của untracked, đổi thì ghi đè ngay lên version hiện hành, vd [store_name]
    first_effective_from: cột ngày làm effective_from cho version ĐẦU TIÊN của key (D12), vd open_date;
                          None khi nguồn không có ngày mở (dim_branch, dim_mcc) → dùng HISTORY_START_DATE
    """

    keys: list[str]
    tracked: list[str]
    untracked: list[str]
    first_effective_from: str | None
    overwrite: tuple[str, ...] = ()

    @classmethod
    def from_config(cls, config: dict) -> Scd2Columns:
        scd = config["scd"]
        return cls(
            keys=config["business_key"],
            tracked=scd["tracked_columns"],
            untracked=scd.get("untracked_columns") or [],
            first_effective_from=scd.get("first_effective_from_column"),
            overwrite=tuple(scd.get("overwrite_columns") or ()),
        )

    def first_effective_from_expr(self) -> str:
        """Biểu thức SQL cho ngày bắt đầu của version đầu: cột ngày mở, hoặc ngày đầu của dữ liệu lịch sử."""
        return self.first_effective_from or f"DATE '{definitions.HISTORY_START_DATE}'"

    def changed(self, stored: str, source: str) -> str:
        """Điều kiện SQL "cột tracked đã đổi" giữa dòng đang lưu và dòng nguồn (hai alias)."""
        actual = row_hash_expr([f"{stored}.{c}" for c in self.tracked])
        return f"({stored}.row_hash <> {source}.row_hash AND {actual} <> {source}.row_hash)"

    def relabeled(self, stored: str, source: str) -> str:
        """Điều kiện SQL "cột overwrite đã đổi"; so sánh coi NULL là một giá trị."""
        return "(" + (_each(f"NOT ({stored}.{{c}} <=> {source}.{{c}})", self.overwrite, " OR ") or "false") + ")"

    @property
    def stored(self) -> list[str]:
        """Cột nghiệp vụ được lưu vào dim (chưa gồm các cột SCD)."""
        return self.keys + self.tracked + self.untracked


def _each(template: str, columns: list[str] | tuple[str, ...], sep: str = ", ") -> str:
    """Lặp một mẫu SQL qua danh sách cột: _each("s.{c}", ["a", "b"]) → "s.a, s.b"."""
    return sep.join(template.format(c=c) for c in columns)


def build_merge_sql(target: str, columns: Scd2Columns, cob_dt: date, *, relabel: bool = True) -> str:
    """Câu MERGE SCD2 cho một ngày (pattern "staged union").

    MERGE chỉ cho mỗi dòng nguồn MỘT hành động, mà key đổi cần HAI hành động (đóng cũ + chèn mới).
    Cách giải: đưa key đổi vào nguồn hai lần, phân biệt bằng cột merge_<key>:
        nhánh 1: merge_<key> = key thật → khớp version hiện hành → WHEN MATCHED     → đóng version cũ
        nhánh 2: merge_<key> = NULL     → không bao giờ khớp     → WHEN NOT MATCHED → chèn version mới
    Key mới chỉ có ở nhánh 1, không khớp gì → WHEN NOT MATCHED → chèn version đầu tiên.
    Key chỉ đổi cột overwrite cũng chỉ có ở nhánh 1 → WHEN MATCHED thứ hai → ghi đè tại chỗ. relabel=False tắt phần này.
    """
    cob = f"DATE '{cob_dt.isoformat()}'"
    open_end = f"DATE '{definitions.OPEN_END_DATE}'"
    keys, stored = columns.keys, columns.stored

    # Điều kiện "dòng nguồn s khớp version hiện hành c của cùng key"
    join_current = _each("c.{c} = s.{c}", keys, " AND ") + " AND c.is_current = true"
    # CASE không có nhánh đúng cho ra NULL nhưng giữ đúng kiểu của cột khóa (UNION ALL cần cùng kiểu)
    null_merge_keys = _each("CASE WHEN false THEN s.{c} END AS merge_{c}", keys)

    relabel = relabel and bool(columns.overwrite)
    relabel_rows = f"\n       OR {columns.relabeled('c', 's')}      -- chỉ đổi cột overwrite" if relabel else ""
    relabel_action = (
        f"WHEN MATCHED AND {columns.relabeled('t', 'u')} THEN\n"
        f"    UPDATE SET {_each('{c} = u.{c}', columns.overwrite)}, _updated_at = current_timestamp()\n"
        if relabel
        else ""
    )
    return f"""
MERGE INTO {target} t
USING (
    -- Nhánh 1: key MỚI hoặc key ĐỔI cột tracked; merge_<key> = key thật.
    --   key đổi: khớp version hiện hành, đóng version cũ
    --   key mới: không khớp, chèn version đầu với effective_from = LEAST(ngày mở, cob_dt)
    SELECT {_each("s.{c} AS merge_{c}", keys)},
           {_each("s.{c}", stored)}, s.row_hash,
           least(coalesce(s.{FIRST_EFFECTIVE_FROM}, {cob}), {cob}) AS new_effective_from
    FROM {SOURCE_VIEW} s
    LEFT JOIN {target} c ON {join_current}
    WHERE c.row_hash IS NULL            -- key chưa có trong dim
       OR {columns.changed("c", "s")}      -- key đã có, cột tracked đổi{relabel_rows}

    UNION ALL

    -- Nhánh 2: CHỈ key đổi; merge_<key> = NULL nên không khớp, chèn version mới từ cob_dt.
    SELECT {null_merge_keys},
           {_each("s.{c}", stored)}, s.row_hash,
           {cob} AS new_effective_from
    FROM {SOURCE_VIEW} s
    JOIN {target} c ON {join_current}
    WHERE {columns.changed("c", "s")}
) u
ON {_each("t.{c} = u.merge_{c}", keys, " AND ")} AND t.is_current = true
WHEN MATCHED AND {columns.changed("t", "u")} THEN
    -- đóng version cũ: hết hiệu lực từ cob_dt (nửa mở, nên ngày cob_dt thuộc version mới)
    UPDATE SET is_current = false, effective_to = {cob}, _updated_at = current_timestamp()
{relabel_action}WHEN NOT MATCHED THEN
    INSERT ({_each("{c}", stored)}, effective_from, effective_to, is_current, row_hash, _updated_at)
    VALUES ({_each("u.{c}", stored)}, u.new_effective_from, {open_end}, true, u.row_hash, current_timestamp())
"""


class ScdType2Job(BaseJob):
    def run(self) -> int:
        if self.ctx.rebuild:
            n_source = self._rebuild()
        else:
            self._check_forward_only(self.ctx.cob_dt)
            n_source = self._merge_one_day(self.ctx.cob_dt)

        total, current = self.spark.sql(f"SELECT count(*), count_if(is_current) FROM {self.target}").first()
        self.log.info("SCD2 %s: %d dòng nguồn, bảng có %d version, %d hiện hành", self.target, n_source, total, current)
        return n_source

    # ------------------------------------------------------------------ một ngày
    def _merge_one_day(self, cob_dt: date, *, replay: bool = False) -> int:
        columns = Scd2Columns.from_config(self.config)

        # Bước 1: nguồn đã chuẩn bị = cột nghiệp vụ + ngày bắt đầu version đầu + row_hash
        source = self._prepare_source(columns, cob_dt).cache()
        n_source = source.count()
        if n_source == 0:
            raise EmptySourceError(f"{self.target}: nguồn rỗng tại cob_dt={cob_dt}")
        require_unique(source, columns.keys, self.target)
        source.createOrReplaceTempView(SOURCE_VIEW)

        join = " AND ".join(f"s.{k} = t.{k}" for k in columns.keys)
        if self.spark.sql(
            f"SELECT 1 FROM {SOURCE_VIEW} s JOIN {self.target} t ON {join} "
            f"WHERE t.is_current AND {columns.changed('t', 's')} "
            f"AND t.effective_from >= DATE '{cob_dt}' LIMIT 1"
        ).count():
            raise DataQualityError(
                f"{self.target}: changed snapshot on existing SCD2 effective day; "
                "use the original immutable Bronze snapshot"
            )
        # Bước 2: một câu MERGE = một commit Iceberg
        relabel = replay or self._is_latest_snapshot(columns, cob_dt)
        self.spark.sql(build_merge_sql(self.target, columns, cob_dt, relabel=relabel))
        source.unpersist()
        return n_source

    def _is_latest_snapshot(self, columns: Scd2Columns, cob_dt: date) -> bool:
        """Chạy lại một ngày cũ không được trả nhãn mới về nhãn cũ: chỉ snapshot Bronze mới nhất được ghi đè."""
        if not columns.overwrite:
            return False
        latest = self.spark.sql(f"SELECT max(cob_dt) FROM {fq(self.config['scd']['bronze_table'])}").first()[0]
        if latest is not None and cob_dt < latest:
            self.log.info("%s: Bronze đã có %s, bỏ qua ghi đè nhãn từ %s", self.target, latest, cob_dt)
            return False
        return True

    def _prepare_source(self, columns: Scd2Columns, cob_dt: date) -> DataFrame:
        """Chạy `sql` của YAML rồi chỉ giữ cột cần cho MERGE.

        Ngày bắt đầu của version đầu được tách thành cột tạm `_first_effective_from` (cột ngày mở của YAML, hoặc
        HISTORY_START_DATE nếu YAML không khai), nên nó không bắt buộc phải lưu vào dim.
        """
        return self.read_sql(cob_dt).selectExpr(
            *columns.stored,
            f"{columns.first_effective_from_expr()} AS {FIRST_EFFECTIVE_FROM}",
            f"{row_hash_expr(columns.tracked)} AS row_hash",
        )

    def _check_forward_only(self, cob_dt: date) -> None:
        """Chạy lại đúng ngày mới nhất được phép (không đổi gì); chạy lùi ngày thì từ chối."""
        latest = self.spark.sql(f"SELECT max(effective_from) FROM {self.target}").first()[0]
        if latest is not None and cob_dt < latest:
            raise ForwardOnlyError(
                f"{self.target}: cob_dt={cob_dt} < max(effective_from)={latest}. SCD2 chỉ chạy tiến; "
                "muốn dựng lại lịch sử dùng --rebuild"
            )

    # ------------------------------------------------------------------ --rebuild
    def _rebuild(self) -> int:
        """Xóa dim rồi phát lại mọi ngày có trong Bronze (≤ cob_dt) theo thứ tự tăng dần."""
        bronze = fq(self.config["scd"]["bronze_table"])
        days = [
            row[0]
            for row in self.spark.sql(
                f"SELECT DISTINCT cob_dt FROM {bronze} WHERE cob_dt <= DATE '{self.ctx.cob_dt}' ORDER BY 1"
            ).collect()
        ]
        if not days:
            raise EmptySourceError(f"{bronze}: không có ngày nào <= {self.ctx.cob_dt} để dựng lại")

        self.log.warning("REBUILD %s: xóa dim và phát lại %d ngày Bronze", self.target, len(days))
        self.spark.sql(f"DELETE FROM {self.target}")
        return sum(self._merge_one_day(day, replay=True) for day in days)


def main(argv: list[str] | None = None) -> int:
    """Chạy riêng lẻ khi học: python -m code_etl.silver.base_job.scd_type2 --configs silver/dim/dim_store.yml ..."""
    from code_etl.run_job import main as run_job_main

    return run_job_main(argv)


if __name__ == "__main__":
    sys.exit(main())
