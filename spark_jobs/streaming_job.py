"""Spark Structured Streaming: Kafka -> lọc / biến đổi / tính VND -> HDFS (CSV).

- Giao dịch hợp lệ  -> HDFS /credit_card/transactions/
- Fraud / Errors? / lỗi parse -> HDFS /credit_card/rejected/  (không quy đổi VND, chỉ lưu để phân tích fraud)
"""
import time

from pyspark.errors import AnalysisException
from pyspark.sql import DataFrame, SparkSession, functions as F, types as T

from common import (CHECKPOINT_PATH, KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC, RATE_PATH,
                    REJECTED_PATH, TRANSACTIONS_PATH, build_spark)

FIELDS = ["User", "Card", "Year", "Month", "Day", "Time", "Amount", "Use Chip",
          "Merchant Name", "Merchant City", "Merchant State", "Zip", "MCC",
          "Errors?", "Is Fraud?"]
SCHEMA = T.StructType([T.StructField(f, T.StringType()) for f in FIELDS])
# Trường bắt buộc phải có giá trị (ngày/giờ/số tiền đã được kiểm tra qua kết quả parse)
REQUIRED_COLS = ["User", "Card", "Merchant_Name", "Merchant_City", "MCC"]


class RateCache:
    """Đọc tỷ giá mới nhất từ HDFS, cache trên driver để không đọc HDFS ở mỗi micro-batch."""

    def __init__(self, spark: SparkSession, ttl_seconds: int = 600):
        self.spark = spark
        self.ttl = ttl_seconds
        self.loaded_at = 0.0
        self.value = None  # (usd_vnd, rate_date, source)

    def get(self):
        if self.value is not None and time.time() - self.loaded_at < self.ttl:
            return self.value
        try:
            row = (self.spark.read.option("header", True).csv(RATE_PATH)
                   .orderBy(F.col("fetched_at").desc()).first())
            if row:
                self.value = (float(row["usd_vnd"]), row["rate_date"], row["source"])
                self.loaded_at = time.time()
        except AnalysisException:
            print(f"[WARN] Chưa có tỷ giá ở {RATE_PATH}. Hãy chạy fetch_exchange_rate.py")
        return self.value


def parse_kafka(raw: DataFrame) -> DataFrame:
    """value (JSON bytes) của Kafka -> 15 cột chuỗi + thời điểm Kafka nhận message."""
    return (raw
            .select(F.col("timestamp").alias("kafka_ts"),
                    F.from_json(F.col("value").cast("string"), SCHEMA).alias("t"))
            .select("kafka_ts", "t.*"))


def transform(parsed: DataFrame) -> DataFrame:
    """Biến đổi không phụ thuộc tỷ giá: định dạng ngày/giờ, làm sạch số tiền, thêm cột phân tích."""
    txn_date = F.make_date(F.col("Year").cast("int"), F.col("Month").cast("int"),
                           F.col("Day").cast("int"))
    txn_time = F.to_timestamp(F.trim(F.col("Time")), "H:mm")

    return parsed.select(
        F.col("User"),
        F.col("Card"),
        F.date_format(txn_date, "dd/MM/yyyy").alias("Transaction_Date"),
        F.date_format(txn_time, "HH:mm:ss").alias("Transaction_Time"),
        F.col("Merchant Name").alias("Merchant_Name"),  # giữ chuỗi: số 19 chữ số
        F.col("Merchant City").alias("Merchant_City"),
        F.col("Merchant State").alias("Merchant_State"),
        F.regexp_replace("Amount", r"[$,]", "").cast("decimal(18,2)").alias("Amount_USD"),
        F.col("Use Chip").alias("Use_Chip"),
        F.col("MCC"),
        F.coalesce(F.col("Errors?"), F.lit("")).alias("Errors"),
        F.trim(F.col("Is Fraud?")).alias("Is_Fraud"),
        # cột phụ cho phần phân tích (*) và Power BI
        F.year(txn_date).alias("Year"),
        F.month(txn_date).alias("Month"),
        F.dayofmonth(txn_date).alias("Day"),
        F.hour(txn_time).alias("Hour"),
        F.date_format(txn_date, "EEEE").alias("Day_Of_Week"),
        F.dayofweek(txn_date).isin(1, 7).alias("Is_Weekend"),
        F.col("kafka_ts").alias("Received_At"),
    )


def split_batch(batch: DataFrame, rate) -> tuple[DataFrame, DataFrame]:
    """Tách 1 micro-batch thành (valid có gắn tỷ giá, rejected có lý do)."""
    is_fraud = F.upper(F.coalesce(F.col("Is_Fraud"), F.lit(""))) == "YES"
    is_error = F.trim(F.col("Errors")) != ""  # Insufficient Balance, Bad PIN... = giao dịch bị từ chối
    is_invalid = (F.col("Transaction_Date").isNull() | F.col("Transaction_Time").isNull()
                  | F.col("Amount_USD").isNull())
    for c in REQUIRED_COLS:  # trống hoặc chỉ có khoảng trắng -> INVALID
        is_invalid = is_invalid | (F.coalesce(F.trim(F.col(c)), F.lit("")) == "")
    is_rejected = is_fraud | is_error | is_invalid

    rejected = (batch.filter(is_rejected)
                .withColumn("Reject_Reason", F.when(is_fraud, "FRAUD")
                            .when(is_error, "ERROR").otherwise("INVALID")))

    usd_vnd, rate_date, rate_source = rate if rate else (None, None, "MISSING")
    valid = (batch.filter(~is_rejected)
             .withColumn("Exchange_Rate", F.lit(usd_vnd).cast("double"))
             .withColumn("Amount_VND", F.round(F.col("Amount_USD") * F.col("Exchange_Rate"), 0))
             .withColumn("Rate_Date", F.lit(rate_date).cast("string"))
             .withColumn("Rate_Source", F.lit(rate_source))
             .withColumn("Processed_At", F.current_timestamp()))
    return valid, rejected


def main() -> None:
    spark = build_spark("credit-card-streaming", with_kafka=True)
    rate_cache = RateCache(spark)

    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
           .option("subscribe", KAFKA_TOPIC)
           .option("startingOffsets", "earliest")
           .option("failOnDataLoss", "false")
           .load())
    transformed = transform(parse_kafka(raw))

    def process_batch(batch: DataFrame, batch_id: int) -> None:
        if batch.isEmpty():
            return
        batch = batch.persist()
        try:
            rate = rate_cache.get()
            valid, rejected = split_batch(batch, rate)
            n_valid, n_rejected = valid.count(), rejected.count()

            # coalesce(1): mỗi batch 1 file, hạn chế file nhỏ; bỏ qua phần rỗng để khỏi sinh file rỗng
            if n_valid:
                valid.coalesce(1).write.mode("append").option("header", True).csv(TRANSACTIONS_PATH)
            if n_rejected:
                rejected.coalesce(1).write.mode("append").option("header", True).csv(REJECTED_PATH)

            print(f"[batch {batch_id}] valid={n_valid} rejected={n_rejected} "
                  f"rate={rate[0] if rate else None}")
        finally:
            batch.unpersist()

    query = (transformed.writeStream
             .foreachBatch(process_batch)
             .option("checkpointLocation", CHECKPOINT_PATH)  # restart không mất/trùng dữ liệu
             .trigger(processingTime="5 seconds")
             .start())
    print(f"Streaming từ Kafka topic '{KAFKA_TOPIC}' -> {TRANSACTIONS_PATH} (Ctrl+C để dừng)")
    query.awaitTermination()


if __name__ == "__main__":
    main()
