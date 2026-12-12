-- =============================================================================
-- Source Oracle XE 21c — danh mục tham chiếu (schema MERCHANT_REF)
-- NGUỒN DUY NHẤT của DDL: compose mount thẳng thư mục này vào container-entrypoint-initdb.d.
-- User MERCHANT_REF do image tạo qua APP_USER/APP_USER_PASSWORD (mật khẩu ở docker/.env).
-- Script chạy bằng SYS, nên đặt CURRENT_SCHEMA để bảng nằm đúng schema.
-- =============================================================================

ALTER SESSION SET CONTAINER = XEPDB1;

-- Múi giờ database: chỉ có hiệu lực sau khi mở lại PDB.
-- Cột DATE/TIMESTAMP của Oracle không mang múi giờ: quy ước giá trị lưu là giờ VN.
ALTER DATABASE SET TIME_ZONE = 'Asia/Ho_Chi_Minh';
ALTER PLUGGABLE DATABASE CLOSE IMMEDIATE;
ALTER PLUGGABLE DATABASE OPEN;
ALTER SESSION SET CURRENT_SCHEMA = MERCHANT_REF;

-- grain: 1 dòng / tỉnh-thành
CREATE TABLE REGION (
    REGION_CODE VARCHAR2(10)  NOT NULL PRIMARY KEY,
    REGION_NAME VARCHAR2(100) NOT NULL,
    AREA        VARCHAR2(10)  NOT NULL CHECK (AREA IN ('NORTH', 'CENTRAL', 'SOUTH'))
);

-- grain: 1 dòng / quận-huyện (D11)
CREATE TABLE DISTRICT (
    DISTRICT_CODE VARCHAR2(10)  NOT NULL PRIMARY KEY,
    DISTRICT_NAME VARCHAR2(100) NOT NULL,
    REGION_CODE   VARCHAR2(10)  NOT NULL REFERENCES REGION (REGION_CODE)
);

-- grain: 1 dòng / chi nhánh, trạng thái hiện tại (D20)
CREATE TABLE BRANCH (
    BRANCH_CODE   VARCHAR2(10)  NOT NULL,
    BRANCH_NAME   VARCHAR2(100) NOT NULL,
    REGION_CODE   VARCHAR2(10)  NOT NULL REFERENCES REGION (REGION_CODE),
    CONSTRAINT PK_BRANCH PRIMARY KEY (BRANCH_CODE)
);

-- grain: 1 dòng / mã ngành MCC, trạng thái hiện tại (D20)
CREATE TABLE MCC (
    MCC_CODE      VARCHAR2(4)   NOT NULL,
    MCC_NAME      VARCHAR2(100) NOT NULL,
    MCC_GROUP     VARCHAR2(20)  NOT NULL,
    CONSTRAINT PK_MCC PRIMARY KEY (MCC_CODE)
);

-- grain: 1 dòng / (merchant, sản phẩm ngân hàng), trạng thái hiện tại (D20)
CREATE TABLE MERCHANT_PRODUCT (
    MERCHANT_ID  VARCHAR2(20) NOT NULL,
    PRODUCT_CODE VARCHAR2(30) NOT NULL
                 CHECK (PRODUCT_CODE IN ('WORKING_CAPITAL_LOAN', 'SAVINGS', 'POS_TERMINAL')),
    STATUS       VARCHAR2(10) NOT NULL CHECK (STATUS IN ('ACTIVE', 'CLOSED')),
    START_DATE   DATE         NOT NULL,
    UPDATED_AT   TIMESTAMP    NOT NULL,
    CONSTRAINT PK_MERCHANT_PRODUCT PRIMARY KEY (MERCHANT_ID, PRODUCT_CODE)
);
