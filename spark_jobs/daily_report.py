"""Batch cuối ngày: tổng hợp theo Merchant x ngày/tháng/năm -> HDFS reports (1 file CSV/báo cáo).

Đọc lại toàn bộ transactions/ rồi ghi đè, nên chạy lại bao nhiêu lần cũng ra cùng kết quả (idempotent).
"""
from pyspark.sql import functions as F

from common import REPORTS_PATH, TRANSACTIONS_PATH, build_spark, read_csv

LEVELS = {
    "merchant_daily": ["Year", "Month", "Day"],
    "merchant_monthly": ["Year", "Month"],
    "merchant_yearly": ["Year"],
}


def main() -> None:
    spark = build_spark("daily-merchant-report")

    tx = (read_csv(spark, TRANSACTIONS_PATH)
          .withColumn("Amount_VND", F.col("Amount_VND").cast("double"))
          .withColumn("Amount_USD", F.col("Amount_USD").cast("double"))
          .withColumn("Year", F.col("Year").cast("int"))
          .withColumn("Month", F.col("Month").cast("int"))
          .withColumn("Day", F.col("Day").cast("int")))

    is_return = F.col("Transaction_Type") == "RETURN"

    def total(amount: str, condition, digits: int):
        return F.round(F.sum(F.when(condition, F.col(amount)).otherwise(0.0)), digits)

    # Total_* là giá trị ròng, giữ tên cũ cho dashboard hiện có (= Net_*)
    metrics = [F.round(F.sum("Amount_VND"), 0).alias("Total_VND"),
               F.round(F.sum("Amount_USD"), 2).alias("Total_USD"),
               F.count("*").alias("Transaction_Count"),
               total("Amount_VND", ~is_return, 0).alias("Gross_VND"),
               total("Amount_VND", is_return, 0).alias("Return_VND"),
               F.round(F.sum("Amount_VND"), 0).alias("Net_VND"),
               total("Amount_USD", ~is_return, 2).alias("Gross_USD"),
               total("Amount_USD", is_return, 2).alias("Return_USD"),
               F.round(F.sum("Amount_USD"), 2).alias("Net_USD"),
               F.count_if(~is_return).alias("Purchase_Count"),
               F.count_if(is_return).alias("Return_Count")]

    for name, keys in LEVELS.items():
        (tx.groupBy(*keys, "Merchant_Name").agg(*metrics)
           .orderBy(*keys, F.desc("Total_VND"))
           .coalesce(1)
           .write.mode("overwrite").option("header", True)
           .csv(f"{REPORTS_PATH}/{name}"))
        print(f"Wrote {REPORTS_PATH}/{name}")

    spark.stop()


if __name__ == "__main__":
    main()
