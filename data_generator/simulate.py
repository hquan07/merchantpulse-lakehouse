"""Mô phỏng nguồn core theo ngày, tất định theo (seed, ngày).

Luồng: với mỗi ngày D từ start_date, `simulate()` áp thay đổi (đổi chi nhánh/MCC/trạng thái, mở
cửa hàng mới), phát snapshot cuối ngày của merchant/store, rồi sinh giao dịch của ngày D.
Mỗi ngày dùng một Random riêng seed từ f"{seed}:{ngày}" nên thêm tham số mới ở ngày sau
không làm xê dịch dữ liệu của ngày trước.

Hàm này thuần Python, không chạm DB — cli.py lo việc nạp, nhờ đó test được không cần Docker.
"""
from __future__ import annotations

import math
import random
from collections.abc import Iterator
from dataclasses import dataclass, field, replace
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

from code_etl.shared.business.definitions import BIZ_TZ
from data_generator import reference as ref

VN_TZ = ZoneInfo(BIZ_TZ)

# Thực thể dành cho kịch bản demo: không nhận thay đổi ngẫu nhiên để kết quả demo luôn đoán trước được
DEMO_STORE = "S000001"
DEMO_BRANCH_MERCHANT = "M000001"   # chủ của DEMO_STORE
DEMO_MCC_MERCHANT = "M000002"

# Trọng số giờ trong ngày (6h–23h), đỉnh trưa và tối
_HOURS = list(range(6, 24))
_HOUR_W = [2, 4, 6, 8, 10, 12, 12, 8, 6, 5, 5, 6, 8, 10, 10, 8, 5, 3]


@dataclass
class Merchant:
    merchant_id: str
    merchant_name: str
    owner_name: str
    owner_phone: str
    tax_code: str
    mcc_code: str
    branch_code: str
    status: str
    onboard_date: date
    updated_at: datetime


@dataclass
class Store:
    store_id: str
    merchant_id: str
    store_name: str
    address: str
    district_code: str
    province_code: str
    mcc_code: str
    branch_code: str
    status: str
    open_date: date
    updated_at: datetime
    has_pos: bool
    factor: float  # độ "đông khách" cố định của cửa hàng


@dataclass
class Txn:
    txn_id: str
    merchant_id: str
    store_id: str
    channel: str
    txn_type: str
    status: str
    amount: int  # VND, nguyên
    original_txn_id: str | None
    terminal_id: str
    event_time: datetime
    created_at: datetime


@dataclass
class DayBatch:
    day: date
    merchants: list[Merchant]       # snapshot cuối ngày, mọi merchant đã onboard
    stores: list[Store]             # snapshot cuối ngày, mọi cửa hàng đã mở
    txns: list[Txn]                 # giao dịch có event_time trong ngày
    accounts: list[tuple]           # snapshot cuối ngày: (account_id, merchant_id, account_no, bank_code,
                                    #  status, opened_date, updated_at)


@dataclass
class _State:
    merchants: dict[str, Merchant] = field(default_factory=dict)
    stores: dict[str, Store] = field(default_factory=dict)
    accounts: dict[str, tuple] = field(default_factory=dict)
    recent_payments: dict[date, list[Txn]] = field(default_factory=dict)
    refunded: set[str] = field(default_factory=set)
    n_merchant: int = 0
    n_store: int = 0


def _ts(day: date, hour: int, rng: random.Random) -> datetime:
    return datetime(day.year, day.month, day.day, hour, rng.randint(0, 59), rng.randint(0, 59), tzinfo=VN_TZ)


def _poisson(rng: random.Random, lam: float) -> int:
    # Knuth: đủ nhanh cho lam nhỏ (cửa hàng có vài giao dịch/ngày)
    if lam <= 0:
        return 0
    limit, k, p = math.exp(-lam), 0, 1.0
    while True:
        p *= rng.random()
        if p <= limit:
            return k
        k += 1


def _midnight(day: date) -> datetime:
    return datetime(day.year, day.month, day.day, 0, 0, 0, tzinfo=VN_TZ)


def _new_merchant(st: _State, rng: random.Random, onboard: date) -> Merchant:
    st.n_merchant += 1
    mid = f"M{st.n_merchant:06d}"
    region = rng.choice(ref.REGION_CODES)
    now = _midnight(onboard)
    m = Merchant(
        merchant_id=mid,
        merchant_name=ref.shop_name(rng),
        owner_name=ref.person_name(rng),
        owner_phone=f"09{rng.randint(10_000_000, 99_999_999)}",
        tax_code=f"{rng.randint(10**9, 10**10 - 1)}",
        mcc_code=rng.choice(ref.MCCS)[0],
        branch_code=rng.choice(ref.BRANCHES_BY_REGION[region]),
        status="ACTIVE",
        onboard_date=onboard,
        updated_at=now,
    )
    st.merchants[mid] = m
    acc_id = f"A{mid[1:]}"
    st.accounts[acc_id] = (acc_id, mid, f"{rng.randint(10**11, 10**12 - 1)}", "BANK01", "ACTIVE", onboard, now)
    return m


def _new_store(st: _State, rng: random.Random, cfg: dict, merchant: Merchant, open_date: date) -> Store:
    st.n_store += 1
    sid = f"S{st.n_store:06d}"
    # tỉnh = tỉnh của chi nhánh quản lý (mã chi nhánh = mã tỉnh + 2 chữ số)
    region = merchant.branch_code[:-2]
    district = f"{region}-D{rng.randint(1, ref.DISTRICTS_PER_PROVINCE)}"
    s = Store(
        store_id=sid,
        merchant_id=merchant.merchant_id,
        store_name=f"{merchant.merchant_name} {rng.randint(1, 99)}",
        address=ref.street_address(rng, district),
        district_code=district,
        province_code=region,
        mcc_code=merchant.mcc_code,
        branch_code=merchant.branch_code,
        status="ACTIVE",
        open_date=open_date,
        updated_at=_midnight(open_date),
        has_pos=rng.random() < cfg["population"]["pos_store_share"],
        factor=math.exp(rng.gauss(0, 0.7)),
    )
    st.stores[sid] = s
    return s


def _apply_changes(st: _State, rng: random.Random, day: date, d_idx: int, cfg: dict) -> None:
    ch = cfg["changes"]
    now = datetime(day.year, day.month, day.day, 2, 0, 0, tzinfo=VN_TZ)
    # sort để thứ tự duyệt không phụ thuộc thứ tự chèn dict
    for mid in sorted(st.merchants):
        m = st.merchants[mid]
        if mid in (DEMO_BRANCH_MERCHANT, DEMO_MCC_MERCHANT):
            continue
        if m.status == "CLOSED" or rng.random() >= ch["merchant_change_rate_per_day"]:
            continue
        kind = rng.choice(["mcc", "branch", "status"])
        if kind == "mcc":
            _change_mcc(st, m, rng.choice([c[0] for c in ref.MCCS if c[0] != m.mcc_code]), now)
        elif kind == "branch":
            m.branch_code = rng.choice(ref.BRANCHES_BY_REGION[rng.choice(ref.REGION_CODES)])
        else:
            m.status = rng.choice(["SUSPENDED", "ACTIVE", "CLOSED"]) if m.status == "ACTIVE" else "ACTIVE"
        m.updated_at = now

    for sid in sorted(st.stores):
        s = st.stores[sid]
        if sid == DEMO_STORE:
            continue
        if s.status == "CLOSED" or rng.random() >= ch["store_change_rate_per_day"]:
            continue
        kind = rng.choice(["branch", "district", "status"])
        if kind == "branch":
            s.branch_code = rng.choice([b for b in ref.BRANCHES_BY_REGION[s.province_code] if b != s.branch_code])
        elif kind == "district":
            s.province_code = rng.choice(ref.REGION_CODES)
            s.district_code = f"{s.province_code}-D{rng.randint(1, ref.DISTRICTS_PER_PROVINCE)}"
            s.branch_code = rng.choice(ref.BRANCHES_BY_REGION[s.province_code])
        else:
            s.status = "CLOSED" if rng.random() < 0.3 else ("SUSPENDED" if s.status == "ACTIVE" else "ACTIVE")
        s.updated_at = now

    # Thay đổi biết trước cho kịch bản demo
    if day.isoformat() == ch.get("force_store_branch_change_date") and DEMO_STORE in st.stores:
        s = st.stores[DEMO_STORE]
        s.branch_code = [b for b in ref.BRANCHES_BY_REGION[s.province_code] if b != s.branch_code][0]
        s.updated_at = now
    if day.isoformat() == ch.get("force_merchant_mcc_change_date") and DEMO_MCC_MERCHANT in st.merchants:
        m = st.merchants[DEMO_MCC_MERCHANT]
        _change_mcc(st, m, [c[0] for c in ref.MCCS if c[0] != m.mcc_code][0], now)
        m.updated_at = now


_BANKS = ("BANK01", "BANK02", "BANK03")


def _apply_account_changes(st: _State, day: date, cfg: dict) -> None:
    """D19. Dùng Random riêng để thêm thay đổi tài khoản mà không xê dịch merchant, store, giao dịch."""
    rng = random.Random(f"{cfg['seed']}:account:{day.isoformat()}")
    rate = cfg["changes"]["account_change_rate_per_day"]
    now = datetime(day.year, day.month, day.day, 2, 0, 0, tzinfo=VN_TZ)
    for acc_id in sorted(st.accounts):
        _, merchant_id, account_no, bank, status, opened, _ = st.accounts[acc_id]
        if status == "CLOSED" or rng.random() >= rate:
            continue
        if rng.random() < 0.4:
            bank = rng.choice([b for b in _BANKS if b != bank])
        elif status == "FROZEN":
            status = "ACTIVE"
        else:
            status = "CLOSED" if rng.random() < 0.3 else "FROZEN"
        st.accounts[acc_id] = (acc_id, merchant_id, account_no, bank, status, opened, now)


def _change_mcc(st: _State, merchant: Merchant, mcc_code: str, now: datetime) -> None:
    merchant.mcc_code = mcc_code
    for s in st.stores.values():  # MCC merchant đổi kéo theo cửa hàng của nó
        if s.merchant_id == merchant.merchant_id:
            s.mcc_code, s.updated_at = mcc_code, now


def _gen_txns(st: _State, rng: random.Random, day: date, d_idx: int, cfg: dict) -> list[Txn]:
    t = cfg["transactions"]
    growth = 1 + t["daily_growth"] * d_idx
    weekend = t["weekend_factor"] if day.weekday() >= 5 else 1.0
    out: list[Txn] = []
    seq = 0
    for sid in sorted(st.stores):
        s = st.stores[sid]
        if s.status != "ACTIVE" or st.merchants[s.merchant_id].status != "ACTIVE":
            continue
        _, _, _, mcc_factor, avg_amount = ref.MCC_BY_CODE[s.mcc_code]
        n = _poisson(rng, t["per_store_day_mean"] * s.factor * mcc_factor * weekend * growth)
        for _ in range(n):
            seq += 1
            hour = rng.choices(_HOURS, _HOUR_W)[0]
            event = _ts(day, hour, rng)
            created = event + timedelta(seconds=rng.randint(1, 5))
            if hour == 23 and rng.random() < t["late_insert_rate"]:
                # ghi vào core sau nửa đêm: event_time ngày D nhưng created_at ngày D+1
                created = _midnight(day) + timedelta(days=1, seconds=rng.randint(1, 600))
            channel = "POS" if s.has_pos and rng.random() < t["pos_channel_share"] else "QR"
            amount = max(1000, int(round(rng.lognormvariate(math.log(avg_amount), 0.6), -3)))
            out.append(Txn(
                txn_id=f"T{day:%Y%m%d}{seq:07d}",
                merchant_id=s.merchant_id,
                store_id=sid,
                channel=channel,
                txn_type="PAYMENT",
                status="FAILED" if rng.random() < t["failed_rate"] else "SUCCESS",
                amount=amount,
                original_txn_id=None,
                terminal_id=f"{sid}-T{1 if channel == 'QR' else rng.randint(1, 2)}",
                event_time=event,
                created_at=created,
            ))

    # Hoàn tiền (D1): dòng REFUND riêng, tính vào ngày hoàn, lag 0..N ngày so với giao dịch gốc
    paid_today = sum(1 for x in out if x.status == "SUCCESS")
    n_refund = int(round(paid_today * t["refund_rate"]))
    candidates: list[Txn] = []
    for lag in range(t["refund_max_lag_days"] + 1):
        pool = out if lag == 0 else st.recent_payments.get(day - timedelta(days=lag), [])
        # Hoàn cùng ngày chỉ với giao dịch gốc trước 23h: bảo đảm event_time hoàn > gốc, không tràn sang ngày sau
        candidates.extend(x for x in pool if x.status == "SUCCESS" and x.txn_type == "PAYMENT"
                          and x.txn_id not in st.refunded and (lag > 0 or x.event_time.hour < 23))
    rng.shuffle(candidates)
    for orig in candidates[:n_refund]:
        seq += 1
        st.refunded.add(orig.txn_id)
        partial = rng.random() < t["partial_refund_share"]
        amount = orig.amount if not partial else max(1000, int(round(orig.amount * rng.uniform(0.2, 0.8), -3)))
        event = _ts(day, rng.choices(_HOURS, _HOUR_W)[0], rng)
        if event < orig.event_time:  # hoàn cùng ngày thì không được sớm hơn giao dịch gốc
            event = orig.event_time + timedelta(minutes=rng.randint(5, 50))  # gốc < 23h nên vẫn trong ngày
        out.append(Txn(
            txn_id=f"T{day:%Y%m%d}{seq:07d}",
            merchant_id=orig.merchant_id, store_id=orig.store_id, channel=orig.channel,
            txn_type="REFUND", status="SUCCESS", amount=amount, original_txn_id=orig.txn_id,
            terminal_id=orig.terminal_id, event_time=event, created_at=event + timedelta(seconds=2),
        ))

    st.recent_payments[day] = [x for x in out if x.txn_type == "PAYMENT"]
    st.recent_payments.pop(day - timedelta(days=t["refund_max_lag_days"] + 1), None)
    return out


def simulate(cfg: dict) -> Iterator[DayBatch]:
    """Sinh lần lượt DayBatch cho từng ngày [start_date, start_date + days)."""
    start = date.fromisoformat(cfg["start_date"])
    seed = cfg["seed"]
    pop = cfg["population"]
    st = _State()

    boot = random.Random(f"{seed}:bootstrap")
    for _ in range(pop["merchants"]):
        m = _new_merchant(st, boot, start - timedelta(days=boot.randint(30, 700)))
        for _ in range(max(1, round(boot.gauss(pop["stores_per_merchant_mean"], 1.2)))):
            _new_store(st, boot, cfg, m, m.onboard_date)

    for d_idx in range(cfg["days"]):
        day = start + timedelta(days=d_idx)
        rng = random.Random(f"{seed}:{day.isoformat()}")
        if d_idx > 0:
            _apply_changes(st, rng, day, d_idx, cfg)
            _apply_account_changes(st, day, cfg)
        for _ in range(_poisson(rng, pop["new_merchant_rate_per_day"] * len(st.merchants))):
            m = _new_merchant(st, rng, day)
            for _ in range(max(1, round(rng.gauss(pop["stores_per_merchant_mean"], 1.2)))):
                _new_store(st, rng, cfg, m, day)
        active = [st.merchants[k] for k in sorted(st.merchants) if st.merchants[k].status == "ACTIVE"]
        for _ in range(_poisson(rng, pop["new_store_rate_per_day"] * len(st.stores))):
            _new_store(st, rng, cfg, rng.choice(active), day)

        yield DayBatch(
            day=day,
            # Sao chép để snapshot của ngày D không bị đổi khi ngày D+1 sửa object gốc
            merchants=[replace(st.merchants[k]) for k in sorted(st.merchants)],
            stores=[replace(st.stores[k]) for k in sorted(st.stores)],
            txns=_gen_txns(st, rng, day, d_idx, cfg),
            accounts=[st.accounts[a] for a in sorted(st.accounts)],
        )
