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

CREATE TABLE IF NOT EXISTS streaming_progress (
    topic           TEXT NOT NULL,
    kafka_partition INT NOT NULL,
    max_offset      BIGINT NOT NULL,
    silver_batch_id BIGINT NOT NULL,
    updated_at      TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (topic, kafka_partition)
);
