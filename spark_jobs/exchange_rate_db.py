"""Module lưu và đọc tỷ giá USD/VND trong PostgreSQL (dùng chung cho job lấy tỷ giá và Spark)."""
from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from zoneinfo import ZoneInfo

import psycopg2
from psycopg2 import errors as pg_errors

VN_TZ = ZoneInfo("Asia/Ho_Chi_Minh")

CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS exchange_rate (
    fetched_at   TIMESTAMPTZ PRIMARY KEY,
    rate_date    DATE NOT NULL,
    usd_vnd      NUMERIC(18, 2) NOT NULL,
    source       VARCHAR(32) NOT NULL,
    published_at TEXT
);
"""


@dataclass(frozen=True)
class ExchangeRateRecord:
    """Bản ghi tỷ giá mới nhất đọc từ PostgreSQL."""

    usd_vnd: float
    rate_date: str
    source: str
    published_at: str
    fetched_at: datetime

    def as_tuple(self) -> tuple[float, str, str]:
        """Trả về bộ (usd_vnd, rate_date, source) tương thích trực tiếp với RateCache."""
        return (self.usd_vnd, self.rate_date, self.source)


def get_connection(connect_timeout: int = 5):
    """Mở kết nối tới database credit_card theo biến môi trường (timeout mặc định 5s)."""
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("CREDIT_CARD_DB", "credit_card"),
        user=os.getenv("POSTGRES_USER", "odap"),
        password=os.getenv("POSTGRES_PASSWORD", "odap_secret"),
        connect_timeout=connect_timeout,
    )


def save_exchange_rate(
    usd_vnd: Decimal | float,
    rate_date: date | str,
    source: str,
    published_at: str = "",
    fetched_at: datetime | None = None,
) -> datetime:
    """Ghi một bản ghi tỷ giá mới vào bảng exchange_rate và trả về thời điểm fetched_at."""
    ts = fetched_at or datetime.now(VN_TZ)
    rate_day = rate_date.isoformat() if isinstance(rate_date, date) else str(rate_date)

    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(CREATE_TABLE_SQL)
            cur.execute(
                """
                INSERT INTO exchange_rate (fetched_at, rate_date, usd_vnd, source, published_at)
                VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT (fetched_at) DO NOTHING
                """,
                (ts, rate_day, Decimal(str(usd_vnd)), source, published_at),
            )
    return ts


def get_latest_exchange_rate() -> ExchangeRateRecord | None:
    """Lấy bản ghi tỷ giá mới nhất từ PostgreSQL; trả về None nếu bảng chưa có dữ liệu."""
    try:
        with get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT usd_vnd, rate_date, source, published_at, fetched_at
                    FROM exchange_rate
                    ORDER BY fetched_at DESC
                    LIMIT 1
                    """
                )
                row = cur.fetchone()
    except pg_errors.UndefinedTable:
        return None

    if row is None:
        return None

    usd_vnd, rate_day, source, published_at, fetched_at = row
    return ExchangeRateRecord(
        usd_vnd=float(usd_vnd),
        rate_date=rate_day.isoformat() if isinstance(rate_day, date) else str(rate_day),
        source=str(source),
        published_at=published_at or "",
        fetched_at=fetched_at,
    )


def get_latest_usd_vnd() -> tuple[float, str, str] | None:
    """Giao diện rút gọn trả về (usd_vnd, rate_date, source) hoặc None nếu chưa có tỷ giá."""
    record = get_latest_exchange_rate()
    return record.as_tuple() if record is not None else None
