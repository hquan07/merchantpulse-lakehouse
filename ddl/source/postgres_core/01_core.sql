-- =============================================================================
-- Source Postgres core (schema core) — nguồn giao dịch merchant
-- NGUỒN DUY NHẤT của DDL này: compose mount thẳng thư mục, không copy sang nơi khác.
-- Chạy tự động lần đầu khởi tạo volume (docker-entrypoint-initdb.d).
-- Quyết định liên quan: D1 (txn append-only), D20 (master ghi đè).
-- =============================================================================

-- Múi giờ mặc định của database nguồn
DO $$ BEGIN
    EXECUTE format('ALTER DATABASE %I SET timezone TO %L', current_database(), 'Asia/Ho_Chi_Minh');
END $$;

CREATE SCHEMA IF NOT EXISTS core;

-- ---------------------------------------------------------------------------
-- merchant — grain: 1 dòng / merchant, trạng thái HIỆN TẠI  [D20]
-- Giống nguồn thật: data_generator ghi đè master mỗi ngày nghiệp vụ. Lịch sử nằm ở Bronze (cob_dt).
-- Không xóa cứng: đóng merchant thì status = 'CLOSED'.
-- ---------------------------------------------------------------------------
CREATE TABLE core.merchant (
    merchant_id   VARCHAR(20)  NOT NULL,
    merchant_name VARCHAR(200) NOT NULL,
    owner_name    VARCHAR(100) NOT NULL,          -- PII, mask trước khi ra Gold (D5)
    owner_phone   VARCHAR(20)  NOT NULL,          -- PII
    tax_code      VARCHAR(20),
    mcc_code      VARCHAR(4)   NOT NULL,          -- tracked SCD2
    branch_code   VARCHAR(10)  NOT NULL,          -- tracked SCD2 (chi nhánh quản lý)
    status        VARCHAR(10)  NOT NULL
                  CHECK (status IN ('ACTIVE', 'SUSPENDED', 'CLOSED')),
    onboard_date  DATE         NOT NULL,
    updated_at    TIMESTAMPTZ  NOT NULL,          -- lần đổi gần nhất của thực thể
    PRIMARY KEY (merchant_id)
);
COMMENT ON TABLE core.merchant IS 'grain: 1 dòng / merchant; trạng thái hiện tại (D20)';

-- ---------------------------------------------------------------------------
-- store — grain: 1 dòng / cửa hàng, trạng thái hiện tại  [D20]
-- ---------------------------------------------------------------------------
CREATE TABLE core.store (
    store_id      VARCHAR(20)  NOT NULL,
    merchant_id   VARCHAR(20)  NOT NULL,
    store_name    VARCHAR(200) NOT NULL,
    address       VARCHAR(300),
    district_code VARCHAR(10)  NOT NULL,          -- tracked SCD2
    province_code VARCHAR(10)  NOT NULL,          -- tracked SCD2, = oracle REGION.region_code
    mcc_code      VARCHAR(4)   NOT NULL,          -- tracked SCD2
    branch_code   VARCHAR(10)  NOT NULL,          -- tracked SCD2
    status        VARCHAR(10)  NOT NULL
                  CHECK (status IN ('ACTIVE', 'SUSPENDED', 'CLOSED')),
    open_date     DATE         NOT NULL,
    updated_at    TIMESTAMPTZ  NOT NULL,
    PRIMARY KEY (store_id)
);
COMMENT ON TABLE core.store IS 'grain: 1 dòng / cửa hàng; trạng thái hiện tại (D20)';

-- ---------------------------------------------------------------------------
-- account — grain: 1 dòng / tài khoản nhận tiền, trạng thái hiện tại  [D20]
-- ---------------------------------------------------------------------------
CREATE TABLE core.account (
    account_id   VARCHAR(20) NOT NULL,
    merchant_id  VARCHAR(20) NOT NULL,
    account_no   VARCHAR(20) NOT NULL,
    bank_code    VARCHAR(10) NOT NULL,
    status       VARCHAR(10) NOT NULL DEFAULT 'ACTIVE'
                 CHECK (status IN ('ACTIVE', 'FROZEN', 'CLOSED')),
    opened_date  DATE        NOT NULL,
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (account_id)
);
COMMENT ON TABLE core.account IS 'grain: 1 dòng / tài khoản nhận tiền; trạng thái hiện tại (D20)';

-- ---------------------------------------------------------------------------
-- payment_txn — grain: 1 dòng / giao dịch. APPEND-ONLY (D1).
-- Hoàn tiền là dòng REFUND riêng, tính vào ngày hoàn. status ghi một lần lúc insert.
-- Không FK tới merchant/store: giữ insert nhanh.
-- ---------------------------------------------------------------------------
CREATE TABLE core.payment_txn (
    txn_id          VARCHAR(40)   PRIMARY KEY,
    merchant_id     VARCHAR(20)   NOT NULL,
    store_id        VARCHAR(20)   NOT NULL,
    channel         VARCHAR(3)    NOT NULL CHECK (channel IN ('QR', 'POS')),
    txn_type        VARCHAR(7)    NOT NULL CHECK (txn_type IN ('PAYMENT', 'REFUND')),
    status          VARCHAR(7)    NOT NULL CHECK (status IN ('SUCCESS', 'FAILED')),
    amount          NUMERIC(18,2) NOT NULL CHECK (amount > 0),
    currency        VARCHAR(3)    NOT NULL DEFAULT 'VND',
    original_txn_id VARCHAR(40),
    terminal_id     VARCHAR(20),
    event_time      TIMESTAMPTZ   NOT NULL,
    created_at      TIMESTAMPTZ   NOT NULL DEFAULT now(),
    CONSTRAINT ck_refund_has_original CHECK (
        (txn_type = 'REFUND' AND original_txn_id IS NOT NULL)
        OR (txn_type = 'PAYMENT' AND original_txn_id IS NULL)
    )
);
COMMENT ON TABLE core.payment_txn IS 'grain: 1 dòng / giao dịch, append-only; REFUND là dòng riêng (D1)';
CREATE INDEX ix_payment_txn_created ON core.payment_txn (created_at);   -- Bronze incremental
CREATE INDEX ix_payment_txn_original ON core.payment_txn (original_txn_id) WHERE original_txn_id IS NOT NULL;
