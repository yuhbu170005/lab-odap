"""Read and update validated analysis thresholds in PostgreSQL."""
from __future__ import annotations

from numbers import Real
from typing import Mapping

from exchange_rate_db import get_connection

DEFAULT_ANALYSIS_CONFIG = {
    "burst_window_minutes": 10,
    "burst_min_transactions": 3,
    "large_amount_percentile": 0.95,
}

CREATE_CONFIG_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS app_config (
    config_key   VARCHAR(64) PRIMARY KEY,
    config_value NUMERIC(10, 4) NOT NULL,
    description  TEXT,
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_by   VARCHAR(64) NOT NULL DEFAULT 'system'
);
"""

CONFIG_DESCRIPTIONS = {
    "burst_window_minutes": "Cửa sổ thời gian (phút) để phát hiện giao dịch liên tiếp",
    "burst_min_transactions": "Số giao dịch tối thiểu trong cửa sổ thời gian để đánh dấu burst",
    "large_amount_percentile": "Phân vị ngưỡng giao dịch giá trị lớn (0 < val < 1)",
}


def validate_analysis_config(values: Mapping[str, object]) -> dict[str, int | float]:
    """Validate all Admin-supplied values before writing any of them."""
    if set(values) != set(DEFAULT_ANALYSIS_CONFIG):
        raise ValueError(
            "Configuration must include exactly: "
            + ", ".join(sorted(DEFAULT_ANALYSIS_CONFIG))
        )

    window = values["burst_window_minutes"]
    if isinstance(window, bool) or not isinstance(window, int) or window < 1:
        raise ValueError("burst_window_minutes must be a positive integer")

    minimum = values["burst_min_transactions"]
    if isinstance(minimum, bool) or not isinstance(minimum, int) or minimum < 2:
        raise ValueError("burst_min_transactions must be an integer greater than or equal to 2")

    percentile = values["large_amount_percentile"]
    if isinstance(percentile, bool) or not isinstance(percentile, Real) or not 0 < percentile < 1:
        raise ValueError("large_amount_percentile must be a number strictly between 0 and 1")

    return {
        "burst_window_minutes": window,
        "burst_min_transactions": minimum,
        "large_amount_percentile": float(percentile),
    }


def ensure_config_table() -> None:
    """Create and seed app_config when an existing Postgres volume skipped init SQL."""
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(CREATE_CONFIG_TABLE_SQL)
            for key, value in DEFAULT_ANALYSIS_CONFIG.items():
                cur.execute(
                    """
                    INSERT INTO app_config (config_key, config_value, description)
                    VALUES (%s, %s, %s)
                    ON CONFLICT (config_key) DO NOTHING
                    """,
                    (key, value, CONFIG_DESCRIPTIONS[key]),
                )


def update_analysis_config(
    values: Mapping[str, object],
    updated_by: str = "airflow",
) -> dict[str, int | float]:
    """Atomically upsert the complete set of validated analysis thresholds."""
    config = validate_analysis_config(values)
    ensure_config_table()
    with get_connection() as conn:
        with conn.cursor() as cur:
            for key, value in config.items():
                cur.execute(
                    """
                    INSERT INTO app_config
                        (config_key, config_value, description, updated_at, updated_by)
                    VALUES (%s, %s, %s, NOW(), %s)
                    ON CONFLICT (config_key) DO UPDATE SET
                        config_value = EXCLUDED.config_value,
                        description = EXCLUDED.description,
                        updated_at = EXCLUDED.updated_at,
                        updated_by = EXCLUDED.updated_by
                    """,
                    (key, value, CONFIG_DESCRIPTIONS[key], updated_by),
                )
    return config


def get_analysis_config() -> dict[str, float]:
    """Return all analysis thresholds, initializing their defaults if needed."""
    ensure_config_table()
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT config_key, config_value FROM app_config")
            stored = {str(key): float(value) for key, value in cur.fetchall()}
    return {
        key: stored.get(key, float(default))
        for key, default in DEFAULT_ANALYSIS_CONFIG.items()
    }
