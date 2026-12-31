"""Compact completed Silver process-date partitions into one CSV file per table and day."""
from __future__ import annotations

from datetime import date, datetime
from uuid import uuid4

from pyspark.sql import SparkSession

from common import CSV_OPTIONS, REJECTED_PATH, TRANSACTIONS_PATH, build_spark, read_csv
from exchange_rate_db import VN_TZ


def is_completed_process_date(partition_name: str, today: date) -> bool:
    prefix = "process_date="
    if not partition_name.startswith(prefix):
        return False
    try:
        partition_date = date.fromisoformat(partition_name[len(prefix):])
    except ValueError:
        return False
    return partition_date < today


def visible_data_file_count(fs, directory) -> int:
    return sum(
        1 for status in fs.listStatus(directory)
        if status.isFile()
        and not status.getPath().getName().startswith((".", "_"))
    )


def compact_partition(spark: SparkSession, partition_path: str) -> bool:
    target = spark._jvm.org.apache.hadoop.fs.Path(partition_path)
    fs = target.getFileSystem(spark._jsc.hadoopConfiguration())
    if not fs.exists(target) or visible_data_file_count(fs, target) <= 1:
        return False

    original = read_csv(spark, partition_path)
    if "transaction_id" not in original.columns:
        raise RuntimeError(f"Silver partition is missing transaction_id: {partition_path}")

    original_count = original.count()
    original_ids = original.select("transaction_id").distinct().count()
    parent = target.getParent()
    token = uuid4().hex
    staging = spark._jvm.org.apache.hadoop.fs.Path(
        parent, f"_compact_tmp_{target.getName()}_{token}"
    )
    backup = spark._jvm.org.apache.hadoop.fs.Path(
        parent, f"_compact_backup_{target.getName()}_{token}"
    )
    backup_created = False

    try:
        (original.coalesce(1).write.mode("errorifexists")
         .options(**CSV_OPTIONS).csv(staging.toString()))

        compacted = read_csv(spark, staging.toString())
        if compacted.columns != original.columns:
            raise RuntimeError(
                f"Compaction changed CSV column order at {partition_path}: "
                f"before={original.columns}, after={compacted.columns}"
            )
        compacted_count = compacted.count()
        compacted_ids = compacted.select("transaction_id").distinct().count()
        if (compacted_count, compacted_ids) != (original_count, original_ids):
            raise RuntimeError(
                f"Compaction changed row/ID counts at {partition_path}: "
                f"before=({original_count}, {original_ids}), "
                f"after=({compacted_count}, {compacted_ids})"
            )

        if not fs.rename(target, backup):
            raise OSError(f"Could not move Silver partition to backup: {target}")
        backup_created = True
        if not fs.rename(staging, target):
            raise OSError(f"Could not publish compacted Silver partition: {staging}")
        if not fs.delete(backup, True):
            raise OSError(f"Could not remove compacted Silver backup: {backup}")
    except Exception as error:
        if backup_created and fs.exists(backup) and not fs.exists(target):
            if not fs.rename(backup, target):
                raise OSError(f"Could not restore Silver partition from backup: {backup}") from error
        if fs.exists(staging) and not fs.delete(staging, True):
            raise OSError(f"Could not remove failed compaction staging path: {staging}") from error
        raise

    print(
        f"Compacted {partition_path}: rows={original_count}, "
        f"distinct_transaction_id={original_ids}",
        flush=True,
    )
    return True


def compact_completed_partitions(
    spark: SparkSession,
    base_path: str,
    today: date,
) -> int:
    base = spark._jvm.org.apache.hadoop.fs.Path(base_path)
    fs = base.getFileSystem(spark._jsc.hadoopConfiguration())
    if not fs.exists(base):
        return 0

    compacted_count = 0
    for status in fs.listStatus(base):
        if not status.isDirectory():
            continue
        partition_name = status.getPath().getName()
        if is_completed_process_date(partition_name, today):
            if compact_partition(spark, status.getPath().toString()):
                compacted_count += 1
    return compacted_count


def main() -> None:
    spark = build_spark("compact-silver")
    try:
        today = datetime.now(VN_TZ).date()
        total = 0
        for path in (TRANSACTIONS_PATH, REJECTED_PATH):
            total += compact_completed_partitions(spark, path, today)
        print(f"Compaction complete: {total} partition(s) compacted", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
