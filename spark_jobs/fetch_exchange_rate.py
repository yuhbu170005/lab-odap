"""Lấy tỷ giá USD/VND từ Vietcombank (API -> fallback Web Scraping) và lưu vào PostgreSQL.

Chạy định kỳ qua Airflow hoặc chạy tay. Nếu lỗi, streaming vẫn dùng tỷ giá gần nhất đang có.
"""
import importlib.util
import sys
from datetime import datetime
from pathlib import Path

from exchange_rate_db import VN_TZ, save_exchange_rate

ROOT = Path(__file__).resolve().parent.parent


def _load_exchange_rate_module():
    """Nạp trực tiếp kafka/exchange_rate.py theo đường dẫn file để tránh trùng tên gói kafka-python."""
    module_path = ROOT / "kafka" / "exchange_rate.py"
    spec = importlib.util.spec_from_file_location("vietcombank_exchange_rate", module_path)
    if spec is None or spec.loader is None:
        raise ImportError(f"Cannot load module from {module_path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def main() -> None:
    exchange_rate_mod = _load_exchange_rate_module()
    rate, source, published_at = exchange_rate_mod.VietcombankExchangeRate().get_usd_vnd(
        force_refresh=True
    )
    print(f"USD/VND = {rate} (source={source}, published={published_at})")

    now_vn = datetime.now(VN_TZ)
    fetched_at = save_exchange_rate(
        usd_vnd=rate,
        rate_date=now_vn.date(),
        source=source,
        published_at=published_at,
        fetched_at=now_vn,
    )
    print(
        "Saved to PostgreSQL table credit_card.exchange_rate "
        f"(fetched_at={fetched_at.isoformat(timespec='seconds')})"
    )


if __name__ == "__main__":
    main()
