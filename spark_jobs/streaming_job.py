"""Spark Structured Streaming: Kafka -> Bronze (dữ liệu thô) -> Silver (lọc trùng, tính VND) trên HDFS.

- Bronze: mọi message, nguyên trạng      -> /credit_card/bronze/                                   (Parquet)
- Silver: giao dịch hợp lệ               -> /credit_card/transactions/process_date=YYYY-MM-DD/     (CSV)
          Fraud / Errors? / lỗi parse    -> /credit_card/rejected/process_date=YYYY-MM-DD/         (CSV, kèm JSON gốc)
- Tiến độ Silver (max Kafka offset): lưu bảng streaming_progress trên PostgreSQL cho Airflow (E12).
"""
import sys
import time
from datetime import date, datetime

import psycopg2
from pyspark.sql import DataFrame, SparkSession, Window, functions as F, types as T
from pyspark.sql.streaming import StreamingQuery

from common import (BRONZE_CHECKPOINT, BRONZE_PATH, CSV_OPTIONS, KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC,
                    REJECTED_PATH, SILVER_CHECKPOINT, STREAM_TRIGGER_SECONDS, TRANSACTIONS_PATH,
                    build_spark, has_data, hdfs_glob, hdfs_mkdirs, read_csv, silver_partition_path)
from exchange_rate_db import VN_TZ, get_latest_exchange_rate
from streaming_progress_db import ensure_progress_table, update_streaming_progress

FIELDS = ["User", "Card", "Year", "Month", "Day", "Time", "Amount", "Use Chip",
          "Merchant Name", "Merchant City", "Merchant State", "Zip", "MCC",
          "Errors?", "Is Fraud?", "transaction_id"]
SCHEMA = T.StructType([T.StructField(f, T.StringType()) for f in FIELDS])
BRONZE_SCHEMA = "value STRING, topic STRING, partition INT, offset BIGINT, timestamp TIMESTAMP"
# Trường bắt buộc phải có giá trị (ngày/giờ/số tiền đã được kiểm tra qua kết quả parse)
REQUIRED_COLS = ["User", "Card", "Merchant_Name", "Merchant_City", "MCC"]
RATE_COLS = ["Exchange_Rate", "Amount_VND", "Rate_Date", "Rate_Source", "Processed_At"]
# Cột thêm sau này nằm cuối bảng để không làm lệch thứ tự cột cũ
NEW_COLS = ["transaction_id", "Zip", "Transaction_Type"]


class RateCache:
    """Đọc tỷ giá mới nhất từ PostgreSQL, cache trên driver để không truy vấn ở mỗi micro-batch."""

    def __init__(self, ttl_seconds: int = 60, max_age_days: int = 1):
        self.ttl = ttl_seconds
        self.max_age_days = max_age_days
        self.checked_at = 0.0
        self.value = None  # (usd_vnd, rate_date, source)

    def load_or_exit(self) -> None:
        """Gọi lúc khởi động: chưa có tỷ giá thì dừng, tránh ghi giao dịch có Amount_VND trống."""
        try:
            record = get_latest_exchange_rate()
        except psycopg2.Error as error:
            sys.exit(f"[ERROR] Không đọc được tỷ giá từ PostgreSQL, chưa xử lý batch nào: {error}")
        if record is None:
            sys.exit("[ERROR] Chưa có tỷ giá trong PostgreSQL, chưa xử lý batch nào. "
                     "Hãy chạy: python spark_jobs/fetch_exchange_rate.py")
        self._store(record)

    def get(self) -> tuple[float, str, str]:
        if time.monotonic() - self.checked_at >= self.ttl:
            try:
                record = get_latest_exchange_rate()
            except psycopg2.Error as error:
                print(f"[WARN] Không đọc được PostgreSQL, dùng tiếp tỷ giá đang cache: {error}")
                record = None
            self._store(record)
        return self.value

    def _store(self, record) -> None:
        # Lỗi cũng tính là đã kiểm tra: chờ hết TTL mới thử lại, không làm chậm từng batch
        self.checked_at = time.monotonic()
        if record is not None:
            self.value = record.as_tuple()
        usd_vnd, rate_date, _ = self.value
        age = (datetime.now(VN_TZ).date() - date.fromisoformat(rate_date)).days
        if age > self.max_age_days:
            print(f"[WARN] Tỷ giá {usd_vnd} đã cũ {age} ngày (rate_date={rate_date}). "
                  "Kiểm tra job fetch_exchange_rate.py")


def parse_bronze(bronze: DataFrame) -> DataFrame:
    """Chuỗi JSON gốc -> các cột chuỗi, kèm giá trị gốc và vị trí trong Kafka."""
    return (bronze
            .withColumn("t", F.from_json("value", SCHEMA))
            .select(F.col("timestamp").alias("kafka_ts"), F.col("value").alias("raw_value"),
                    "topic", "partition", "offset", "t.*"))


def transform(parsed: DataFrame) -> DataFrame:
    """Biến đổi không phụ thuộc tỷ giá: định dạng ngày/giờ, làm sạch số tiền, thêm cột phân tích."""
    txn_date = F.make_date(F.col("Year").cast("int"), F.col("Month").cast("int"),
                           F.col("Day").cast("int"))
    txn_time = F.to_timestamp(F.trim(F.col("Time")), "H:mm")

    amount_usd = F.regexp_replace("Amount", r"[$,]", "").cast("decimal(18,2)")
    # Message thiếu ID hoặc JSON hỏng: lấy hash của chuỗi gốc, vì ID NULL sẽ không lọc trùng được
    transaction_id = F.coalesce(
        F.when(F.trim("transaction_id") != "", F.trim("transaction_id")),
        F.sha2("raw_value", 256),
        F.sha2(F.concat_ws("-", "topic", "partition", "offset"), 256))

    return parsed.select(
        F.col("User"),
        F.col("Card"),
        F.date_format(txn_date, "dd/MM/yyyy").alias("Transaction_Date"),
        F.date_format(txn_time, "HH:mm:ss").alias("Transaction_Time"),
        F.col("Merchant Name").alias("Merchant_Name"),  # giữ chuỗi: số 19 chữ số
        F.col("Merchant City").alias("Merchant_City"),
        F.col("Merchant State").alias("Merchant_State"),
        amount_usd.alias("Amount_USD"),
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
        # split_batch đưa các cột dưới đây xuống cuối bảng, giữ nguyên thứ tự cột cũ
        transaction_id.alias("transaction_id"),
        F.col("Zip"),
        F.when(amount_usd < 0, "RETURN").when(amount_usd >= 0, "PURCHASE").alias("Transaction_Type"),
        # 1 bản ghi = 1 dòng CSV; bản nguyên vẹn từng ký tự nằm ở Bronze
        F.regexp_replace(F.regexp_replace("raw_value", "\r", r"\\r"), "\n", r"\\n").alias("Raw_Value"),
        F.col("topic"),
        F.col("partition"),
        F.col("offset"),
    )


def split_batch(batch: DataFrame, rate: tuple[float, str, str]) -> tuple[DataFrame, DataFrame]:
    """Tách 1 micro-batch thành (valid có gắn tỷ giá, rejected có lý do)."""
    base = [c for c in batch.columns if c not in (*NEW_COLS, "Raw_Value")]
    is_fraud = F.upper(F.coalesce(F.col("Is_Fraud"), F.lit(""))) == "YES"
    is_error = F.trim(F.col("Errors")) != ""  # Insufficient Balance, Bad PIN... = giao dịch bị từ chối
    is_invalid = (F.col("Transaction_Date").isNull() | F.col("Transaction_Time").isNull()
                  | F.col("Amount_USD").isNull())
    for c in REQUIRED_COLS:  # trống hoặc chỉ có khoảng trắng -> INVALID
        is_invalid = is_invalid | (F.coalesce(F.trim(F.col(c)), F.lit("")) == "")
    is_rejected = is_fraud | is_error | is_invalid

    rejected = (batch.filter(is_rejected)
                .withColumn("Reject_Reason", F.when(is_fraud, "FRAUD")
                            .when(is_error, "ERROR").otherwise("INVALID"))
                .select(*base, "Reject_Reason", *NEW_COLS, "Raw_Value"))

    usd_vnd, rate_date, rate_source = rate
    valid = (batch.filter(~is_rejected)
             .withColumn("Exchange_Rate", F.lit(usd_vnd).cast("double"))
             .withColumn("Amount_VND", F.round(F.col("Amount_USD") * F.col("Exchange_Rate"), 0))
             .withColumn("Rate_Date", F.lit(rate_date).cast("string"))
             .withColumn("Rate_Source", F.lit(rate_source))
             .withColumn("Processed_At", F.current_timestamp())
             .select(*base, *RATE_COLS, *NEW_COLS))
    return valid, rejected


def load_written_ids(spark: SparkSession) -> set[str]:
    """Mọi transaction_id đã có ở transactions/ và rejected/. Chỉ đọc HDFS một lần lúc khởi động."""
    ids: set[str] = set()
    for path in (TRANSACTIONS_PATH, REJECTED_PATH):
        if not has_data(spark, path):
            continue
        df = read_csv(spark, path)
        if "transaction_id" not in df.columns:
            raise RuntimeError(f"{path} chứa dữ liệu cũ không có transaction_id. "
                               "Hãy reset dữ liệu theo mục 4 của README")
        ids.update(row[0] for row in df.select("transaction_id").collect())
    return ids


def drop_duplicates_in_batch(batch: DataFrame) -> DataFrame:
    """Mỗi transaction_id giữ lại message đến Kafka trước."""
    order = Window.partitionBy("transaction_id").orderBy("partition", "offset")
    return (batch.withColumn("rn", F.row_number().over(order))
            .filter("rn = 1").drop("rn", "topic", "partition", "offset"))


def start_bronze(spark: SparkSession) -> StreamingQuery:
    """Kafka -> Bronze: lưu nguyên trạng, không parse, không lọc.

    File sink của Spark ghi danh sách file đã commit vào _spark_metadata nên chạy lại không bị trùng.
    """
    return (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
            .option("subscribe", KAFKA_TOPIC)
            .option("startingOffsets", "earliest")
            .option("failOnDataLoss", "false")
            .load()
            .selectExpr("CAST(value AS STRING) AS value", "topic", "partition", "offset", "timestamp")
            .writeStream.queryName("bronze").format("parquet")
            .option("path", BRONZE_PATH)
            .option("checkpointLocation", BRONZE_CHECKPOINT)
            .trigger(processingTime=f"{STREAM_TRIGGER_SECONDS} seconds")
            .start())


def start_silver(spark: SparkSession, rate_cache: RateCache, written_ids: set[str]) -> StreamingQuery:
    """Bronze -> Silver: parse, lọc trùng, tách lỗi, đổi VND.

    written_ids nằm trong RAM của driver nên thời gian lọc trùng không tăng theo số file trên HDFS.
    """

    def process_batch(batch: DataFrame, batch_id: int) -> None:
        started = time.monotonic()
        batch = batch.persist()
        fresh = None
        try:
            n_read = batch.count()
            if n_read == 0:
                return
            # Lấy mốc offset lớn nhất của batch trước khi drop các cột metadata Kafka
            batch_offsets = [
                (row["topic"], int(row["partition"]), int(row["max_offset"]))
                for row in (batch.groupBy("topic", "partition")
                            .agg(F.max("offset").alias("max_offset"))
                            .collect())
            ]
            fresh = drop_duplicates_in_batch(batch)
            # E31: ghi PostgreSQL phải lấy dữ liệu TẠI ĐÂY (trước left_anti) với ON CONFLICT DO NOTHING.
            # Nếu lấy sau left_anti, dòng đã kịp vào HDFS trước khi crash sẽ không bao giờ vào PostgreSQL.
            batch_ids = {row[0] for row in batch.select("transaction_id").distinct().collect()}
            already_written = batch_ids & written_ids
            if already_written:
                seen = spark.createDataFrame([(i,) for i in already_written], "transaction_id STRING")
                fresh = fresh.join(seen, "transaction_id", "left_anti")
            fresh = fresh.persist()

            rate = rate_cache.get()
            valid, rejected = split_batch(fresh, rate)
            n_valid, n_rejected = valid.count(), rejected.count()

            # Ghi theo thư mục ngày xử lý (giờ Việt Nam) để E11 compact các ngày đã qua
            process_date = datetime.now(VN_TZ).strftime("%Y-%m-%d")
            # coalesce(1): mỗi batch 1 file, hạn chế file nhỏ; bỏ qua phần rỗng để khỏi sinh file rỗng
            if n_valid:
                (valid.coalesce(1).write.mode("append").options(**CSV_OPTIONS)
                 .csv(silver_partition_path(TRANSACTIONS_PATH, process_date)))
            if n_rejected:
                (rejected.coalesce(1).write.mode("append").options(**CSV_OPTIONS)
                 .csv(silver_partition_path(REJECTED_PATH, process_date)))
            # Chỉ ghi nhớ ID và tiến độ offset sau khi CẢ HAI bảng đã ghi xong.
            written_ids.update(batch_ids)
            try:
                update_streaming_progress(batch_offsets, batch_id)
            except psycopg2.Error as error:
                print(f"[WARN] Không cập nhật được streaming_progress trên PostgreSQL: {error}",
                      flush=True)

            max_off_str = ",".join(f"p{p}:{o}" for _, p, o in batch_offsets)
            print(f"[batch {batch_id}] date={process_date} max_offset={max_off_str} "
                  f"read={n_read} valid={n_valid} rejected={n_rejected} "
                  f"duplicates={n_read - n_valid - n_rejected} rate={rate[0]} "
                  f"time={time.monotonic() - started:.1f}s", flush=True)
        finally:
            if fresh is not None:
                fresh.unpersist()
            batch.unpersist()

    bronze = spark.readStream.schema(BRONZE_SCHEMA).parquet(BRONZE_PATH)
    return (transform(parse_bronze(bronze)).writeStream.queryName("silver")
            # foreachBatch chỉ đảm bảo at-least-once: checkpoint giúp không mất dữ liệu, còn batch chạy
            # lại sau crash không bị ghi trùng là nhờ đối chiếu với written_ids ở trên.
            .foreachBatch(process_batch)
            .option("checkpointLocation", SILVER_CHECKPOINT)
            .trigger(processingTime=f"{STREAM_TRIGGER_SECONDS} seconds")
            .start())


def main() -> None:
    rate_cache = RateCache()
    rate_cache.load_or_exit()
    ensure_progress_table()

    spark = build_spark("credit-card-streaming", with_kafka=True)
    try:
        written_ids = load_written_ids(spark)
        print(f"Đã nạp {len(written_ids)} transaction_id từ HDFS", flush=True)
        hdfs_mkdirs(spark, BRONZE_PATH)
        start_bronze(spark)
        # Silver phải thấy _spark_metadata ngay từ đầu, nếu không sẽ đọc cả file Bronze chưa commit
        if not hdfs_glob(spark, f"{BRONZE_PATH}/_spark_metadata"):
            raise RuntimeError("Bronze sink chưa tạo _spark_metadata")
        start_silver(spark, rate_cache, written_ids)
        print(f"Streaming '{KAFKA_TOPIC}' -> {BRONZE_PATH} -> {TRANSACTIONS_PATH} (Ctrl+C để dừng)",
              flush=True)
        # Một query dừng/lỗi thì dừng cả job, không để một nửa chạy ngầm
        spark.streams.awaitAnyTermination()
    finally:
        for query in spark.streams.active:
            query.stop()
        spark.stop()


if __name__ == "__main__":
    main()
