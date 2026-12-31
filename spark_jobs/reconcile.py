"""Reconcile Bronze and Silver transaction IDs and amounts at a fixed Kafka offset."""
from __future__ import annotations

import json
import os
from decimal import Decimal
from typing import Mapping

from pyspark.sql import DataFrame, SparkSession, Window, functions as F

from common import (BRONZE_PATH, REJECTED_PATH, TRANSACTIONS_PATH, build_spark, has_data,
                    read_csv)
from streaming_job import BRONZE_SCHEMA, parse_bronze, transform


def parse_target_offsets(raw: str) -> dict[int, int]:
    try:
        decoded = json.loads(raw)
    except json.JSONDecodeError as error:
        raise ValueError("TARGET_END_OFFSETS must contain a JSON object") from error
    if not isinstance(decoded, dict):
        raise ValueError("TARGET_END_OFFSETS must contain a JSON object")

    offsets: dict[int, int] = {}
    for partition, end_offset in decoded.items():
        try:
            partition_id = int(partition)
        except (TypeError, ValueError) as error:
            raise ValueError(f"Invalid Kafka partition: {partition!r}") from error
        if isinstance(end_offset, bool) or not isinstance(end_offset, int) or end_offset < 0:
            raise ValueError(f"Invalid exclusive end offset for partition {partition_id}")
        offsets[partition_id] = end_offset
    return offsets


def read_bronze_at_offsets(
    spark: SparkSession,
    topic: str,
    target_end_offsets: Mapping[int, int],
) -> DataFrame:
    if not has_data(spark, BRONZE_PATH):
        if any(target > 0 for target in target_end_offsets.values()):
            raise FileNotFoundError(f"Kafka target has data but Bronze is empty at {BRONZE_PATH}")
        return spark.createDataFrame([], BRONZE_SCHEMA)

    bronze = spark.read.schema(BRONZE_SCHEMA).parquet(BRONZE_PATH)
    condition = F.lit(False)
    for partition, end_offset in target_end_offsets.items():
        if end_offset:
            condition = condition | (
                (F.col("topic") == topic)
                & (F.col("partition") == partition)
                & (F.col("offset") < end_offset)
            )
    at_target = bronze.filter(condition)
    return transform(parse_bronze(at_target))


def read_silver_outputs(spark: SparkSession, target_ids: DataFrame) -> DataFrame:
    frames = []
    for path in (TRANSACTIONS_PATH, REJECTED_PATH):
        if not has_data(spark, path):
            continue
        silver = read_csv(spark, path)
        if "transaction_id" not in silver.columns or "Amount_USD" not in silver.columns:
            raise RuntimeError(f"Silver output is missing transaction_id or Amount_USD: {path}")
        frames.append(
            silver.select(
                "transaction_id",
                F.col("Amount_USD").cast("decimal(18,2)").alias("Amount_USD"),
            ).join(target_ids, "transaction_id", "inner")
        )

    if not frames:
        return spark.createDataFrame(
            [],
            "transaction_id STRING, Amount_USD DECIMAL(18,2)",
        )
    result = frames[0]
    for frame in frames[1:]:
        result = result.unionByName(frame)
    return result


def reconcile_offsets(
    spark: SparkSession,
    topic: str,
    target_end_offsets: Mapping[int, int],
) -> dict[str, int | Decimal]:
    source = read_bronze_at_offsets(spark, topic, target_end_offsets).persist()
    try:
        bronze_rows = source.count()
        unique_source = (
            source.withColumn(
                "_rn",
                F.row_number().over(
                    Window.partitionBy("transaction_id").orderBy("partition", "offset")
                ),
            )
            .filter(F.col("_rn") == 1)
            .drop("_rn")
            .persist()
        )
        try:
            source_ids = {
                row["transaction_id"]
                for row in unique_source.select("transaction_id").collect()
            }
            duplicate_input_rows = bronze_rows - len(source_ids)
            source_summary = unique_source.agg(
                F.sum("Amount_USD").alias("amount_sum"),
                F.sum(F.when(F.col("Amount_USD").isNull(), 1).otherwise(0)).alias("invalid_amounts"),
            ).first()
            source_amount_sum = source_summary["amount_sum"] or Decimal("0")
            source_invalid_amounts = int(source_summary["invalid_amounts"] or 0)

            target_ids = spark.createDataFrame(
                [(transaction_id,) for transaction_id in source_ids],
                "transaction_id STRING",
            )
            outputs = read_silver_outputs(spark, target_ids).persist()
            try:
                silver_rows = outputs.count()
                silver_ids = {
                    row["transaction_id"]
                    for row in outputs.select("transaction_id").distinct().collect()
                }
                duplicate_silver_ids = (
                    outputs.groupBy("transaction_id")
                    .count()
                    .filter(F.col("count") > 1)
                    .count()
                )
                silver_summary = outputs.agg(
                    F.sum("Amount_USD").alias("amount_sum"),
                    F.sum(F.when(F.col("Amount_USD").isNull(), 1).otherwise(0)).alias("invalid_amounts"),
                ).first()
                silver_amount_sum = silver_summary["amount_sum"] or Decimal("0")
                silver_invalid_amounts = int(silver_summary["invalid_amounts"] or 0)
            finally:
                outputs.unpersist()
        finally:
            unique_source.unpersist()

        missing_ids = source_ids - silver_ids
        unexpected_ids = silver_ids - source_ids
        report: dict[str, int | Decimal] = {
            "bronze_rows": bronze_rows,
            "bronze_unique_ids": len(source_ids),
            "duplicate_input_rows": duplicate_input_rows,
            "silver_rows": silver_rows,
            "silver_duplicate_ids": int(duplicate_silver_ids),
            "missing_ids": len(missing_ids),
            "unexpected_ids": len(unexpected_ids),
            "bronze_invalid_amounts": source_invalid_amounts,
            "silver_invalid_amounts": silver_invalid_amounts,
            "bronze_amount_sum": source_amount_sum,
            "silver_amount_sum": silver_amount_sum,
        }
        print(f"Reconciliation at target offsets {dict(target_end_offsets)}: {report}", flush=True)

        expected_bronze_rows = silver_rows + duplicate_input_rows
        if bronze_rows != expected_bronze_rows:
            raise RuntimeError(
                f"Row reconciliation failed: Bronze={bronze_rows}, "
                f"Silver={silver_rows}, input duplicates={duplicate_input_rows}"
            )
        if missing_ids or unexpected_ids or duplicate_silver_ids:
            sample = sorted(missing_ids)[:10]
            raise RuntimeError(
                "transaction_id reconciliation failed: "
                f"missing={len(missing_ids)}, unexpected={len(unexpected_ids)}, "
                f"duplicate Silver IDs={duplicate_silver_ids}, missing sample={sample}"
            )
        if source_invalid_amounts != silver_invalid_amounts:
            raise RuntimeError(
                "Invalid Amount_USD count differs: "
                f"Bronze={source_invalid_amounts}, Silver={silver_invalid_amounts}"
            )
        if source_amount_sum != silver_amount_sum:
            raise RuntimeError(
                f"Amount_USD sum differs: Bronze={source_amount_sum}, Silver={silver_amount_sum}"
            )
        return report
    finally:
        source.unpersist()


def main() -> None:
    topic = os.getenv("KAFKA_TOPIC", "credit-card-transactions")
    raw_offsets = os.getenv("TARGET_END_OFFSETS")
    if raw_offsets is None:
        raise RuntimeError("TARGET_END_OFFSETS is required; run the Airflow readiness sensor first")
    target_end_offsets = parse_target_offsets(raw_offsets)

    spark = build_spark("bronze-silver-reconciliation")
    try:
        reconcile_offsets(spark, topic, target_end_offsets)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
