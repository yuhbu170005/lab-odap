"""Batch cuối ngày: tổng hợp theo Merchant x ngày/tháng/năm -> HDFS reports (1 file CSV/báo cáo).

Đọc Silver, tạo báo cáo Merchant và fraud, rồi thay từng báo cáo trên HDFS sau khi ghi staging thành công.
"""
from uuid import uuid4

from pyspark.sql import functions as F
from pyspark.sql import DataFrame, SparkSession

from common import (CSV_OPTIONS, REJECTED_PATH, REPORTS_PATH, TRANSACTIONS_PATH,
                    build_spark, has_data, read_csv)

LEVELS = {
    "merchant_daily": ["Year", "Month", "Day"],
    "merchant_monthly": ["Year", "Month"],
    "merchant_yearly": ["Year"],
}

FRAUD_LEVELS = {
    "fraud_by_merchant": ["Merchant_Name"],
    "fraud_by_city": ["Merchant_City"],
    "fraud_by_hour": ["Hour"],
    "fraud_by_card": ["User", "Card"],
}

FRAUD_DIMENSIONS = ["User", "Card", "Merchant_Name", "Merchant_City", "Hour"]


def build_fraud_reports(
    transactions: DataFrame,
    rejected: DataFrame | None,
) -> dict[str, DataFrame]:
    """Aggregate fraud against all deduplicated Silver rows, grouped by each requested dimension."""
    all_rows = transactions.select(*FRAUD_DIMENSIONS).withColumn("_is_fraud", F.lit(0))
    if rejected is not None:
        rejected_rows = rejected.select(
            *FRAUD_DIMENSIONS,
            F.when(F.upper(F.col("Reject_Reason")) == "FRAUD", 1).otherwise(0).alias("_is_fraud"),
        )
        all_rows = all_rows.unionByName(rejected_rows)

    all_rows = all_rows.withColumn("Hour", F.col("Hour").cast("int"))
    reports = {}
    for name, keys in FRAUD_LEVELS.items():
        reports[name] = (
            all_rows.groupBy(*keys)
            .agg(
                F.count("*").alias("Total_Transactions"),
                F.sum("_is_fraud").alias("Fraud_Count"),
            )
            .withColumn(
                "Fraud_Rate",
                F.round(F.col("Fraud_Count") / F.col("Total_Transactions"), 6),
            )
            .orderBy(F.desc("Fraud_Count"), *[F.asc(key) for key in keys])
        )
    return reports


def write_csv_safely(spark: SparkSession, dataframe: DataFrame, output_path: str) -> None:
    """Write to a hidden sibling path, then replace the published directory on HDFS."""
    target = spark._jvm.org.apache.hadoop.fs.Path(output_path)
    parent = target.getParent()
    if parent is None:
        raise ValueError(f"Report path must have a parent directory: {output_path}")

    fs = target.getFileSystem(spark._jsc.hadoopConfiguration())
    if not fs.mkdirs(parent) and not fs.exists(parent):
        raise OSError(f"Could not create report directory: {parent}")

    token = uuid4().hex
    staging = spark._jvm.org.apache.hadoop.fs.Path(parent, f"_{target.getName()}_staging_{token}")
    backup = spark._jvm.org.apache.hadoop.fs.Path(parent, f"_{target.getName()}_backup_{token}")
    backup_created = False

    try:
        (dataframe.coalesce(1).write.mode("errorifexists")
         .options(**CSV_OPTIONS).csv(staging.toString()))

        if fs.exists(target):
            if not fs.rename(target, backup):
                raise OSError(f"Could not move previous report out of the way: {target}")
            backup_created = True

        if not fs.rename(staging, target):
            raise OSError(f"Could not publish staged report: {staging}")

        if backup_created and not fs.delete(backup, True):
            raise OSError(f"Could not remove previous report backup: {backup}")
    except Exception as error:
        if backup_created and fs.exists(backup) and not fs.exists(target):
            if not fs.rename(backup, target):
                raise OSError(f"Could not restore previous report from: {backup}") from error
        if fs.exists(staging) and not fs.delete(staging, True):
            raise OSError(f"Could not remove failed report staging directory: {staging}") from error
        raise


def main() -> None:
    spark = build_spark("daily-merchant-report")
    try:
        if not has_data(spark, TRANSACTIONS_PATH):
            raise FileNotFoundError(f"No Silver transactions found at {TRANSACTIONS_PATH}")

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
            report = (tx.groupBy(*keys, "Merchant_Name").agg(*metrics)
                      .orderBy(*keys, F.desc("Total_VND")))
            path = f"{REPORTS_PATH}/{name}"
            write_csv_safely(spark, report, path)
            print(f"Wrote {path}")

        rejected = read_csv(spark, REJECTED_PATH) if has_data(spark, REJECTED_PATH) else None
        for name, report in build_fraud_reports(tx, rejected).items():
            path = f"{REPORTS_PATH}/{name}"
            write_csv_safely(spark, report, path)
            print(f"Wrote {path}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
