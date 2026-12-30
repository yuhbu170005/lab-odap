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

CREATE TABLE IF NOT EXISTS app_config (
    config_key   VARCHAR(64) PRIMARY KEY,
    config_value NUMERIC(10, 4) NOT NULL,
    description  TEXT,
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_by   VARCHAR(64) NOT NULL DEFAULT 'system'
);

INSERT INTO app_config (config_key, config_value, description)
VALUES
    ('burst_window_minutes', 10, 'Cửa sổ thời gian (phút) để phát hiện giao dịch liên tiếp'),
    ('burst_min_transactions', 3, 'Số giao dịch tối thiểu trong cửa sổ thời gian để đánh dấu burst'),
    ('large_amount_percentile', 0.95, 'Phân vị ngưỡng giao dịch giá trị lớn (0 < val < 1)')
ON CONFLICT (config_key) DO NOTHING;