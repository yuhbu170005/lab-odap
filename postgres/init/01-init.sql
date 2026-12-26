-- Khởi tạo database riêng cho pipeline thẻ tín dụng và bảng lịch sử tỷ giá
CREATE DATABASE credit_card;

\connect credit_card;

CREATE TABLE IF NOT EXISTS exchange_rate (
    fetched_at   TIMESTAMPTZ PRIMARY KEY,
    rate_date    DATE NOT NULL,
    usd_vnd      NUMERIC(18, 2) NOT NULL,
    source       VARCHAR(32) NOT NULL,
    published_at TEXT
);
