"""Lấy tỷ giá USD/VND từ Vietcombank (API -> fallback Web Scraping) và append vào HDFS.

Chạy 1 lần/ngày (thủ công hoặc qua Airflow). Nếu fail, streaming vẫn dùng tỷ giá gần nhất trên HDFS.
"""
import sys
from datetime import date, datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "kafka"))  # tái sử dụng kafka/exchange_rate.py

from exchange_rate import VietcombankExchangeRate  # noqa: E402
from common import RATE_PATH, build_spark  # noqa: E402


def main() -> None:
    # Gọi web TRƯỚC khi khởi động Spark: nếu Vietcombank lỗi thì fail nhanh, không tốn thời gian start JVM
    rate, source, published_at = VietcombankExchangeRate().get_usd_vnd(force_refresh=True)
    print(f"USD/VND = {rate} (source={source}, published={published_at})")

    spark = build_spark("fetch-exchange-rate")
    df = spark.createDataFrame(
        [(date.today().isoformat(), float(rate), source, published_at,
          datetime.now().isoformat(timespec="seconds"))],
        "rate_date string, usd_vnd double, source string, published_at string, fetched_at string",
    )
    df.coalesce(1).write.mode("append").option("header", True).csv(RATE_PATH)
    print(f"Saved to {RATE_PATH}")
    spark.stop()


if __name__ == "__main__":
    main()
