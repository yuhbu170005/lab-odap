"""Lưu và đọc mốc Kafka offset lớn nhất mà Silver đã ghi xong trên PostgreSQL (phục vụ E12 Readiness)."""
from __future__ import annotations

from datetime import datetime
from typing import Iterable, Mapping

from psycopg2 import errors as pg_errors

from exchange_rate_db import VN_TZ, get_connection

CREATE_PROGRESS_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS streaming_progress (
    topic           TEXT NOT NULL,
    kafka_partition INT NOT NULL,
    max_offset      BIGINT NOT NULL,
    silver_batch_id BIGINT NOT NULL,
    updated_at      TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (topic, kafka_partition)
);
"""


def ensure_progress_table() -> None:
    """Tạo bảng streaming_progress nếu chưa có (hỗ trợ volume Postgres đã khởi tạo từ trước)."""
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(CREATE_PROGRESS_TABLE_SQL)


def update_streaming_progress(
    partition_offsets: Iterable[tuple[str, int, int]],
    silver_batch_id: int,
    updated_at: datetime | None = None,
) -> None:
    """Cập nhật max_offset cho từng (topic, kafka_partition) sau khi Silver đã ghi xong HDFS.

    Dùng GREATEST để offset không bao giờ bị ghi lùi khi batch chạy lại.
    """
    rows = list(partition_offsets)
    if not rows:
        return
    ts = updated_at or datetime.now(VN_TZ)
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(CREATE_PROGRESS_TABLE_SQL)
            for topic, partition, max_offset in rows:
                cur.execute(
                    """
                    INSERT INTO streaming_progress
                        (topic, kafka_partition, max_offset, silver_batch_id, updated_at)
                    VALUES (%s, %s, %s, %s, %s)
                    ON CONFLICT (topic, kafka_partition) DO UPDATE SET
                        max_offset = GREATEST(streaming_progress.max_offset, EXCLUDED.max_offset),
                        silver_batch_id = GREATEST(streaming_progress.silver_batch_id, EXCLUDED.silver_batch_id),
                        updated_at = EXCLUDED.updated_at
                    """,
                    (topic, int(partition), int(max_offset), int(silver_batch_id), ts),
                )


def get_streaming_progress(topic: str) -> dict[int, int]:
    """Return {partition: inclusive max_offset} committed to Silver for this topic."""
    try:
        with get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT kafka_partition, max_offset
                    FROM streaming_progress
                    WHERE topic = %s
                    """,
                    (topic,),
                )
                return {int(p): int(o) for p, o in cur.fetchall()}
    except pg_errors.UndefinedTable:
        return {}


def has_reached_target_offsets(
    processed_max_offsets: Mapping[int, int],
    target_end_offsets: Mapping[int, int],
) -> bool:
    """Check inclusive processed offsets against Kafka's exclusive end offsets."""
    for partition, end_offset in target_end_offsets.items():
        if end_offset < 0:
            raise ValueError(f"Kafka end offset cannot be negative: {end_offset}")
        if end_offset == 0:
            continue
        if processed_max_offsets.get(partition, -1) < end_offset - 1:
            return False
    return True
