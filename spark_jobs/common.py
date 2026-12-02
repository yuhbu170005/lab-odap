"""Cấu hình dùng chung cho các Spark job: SparkSession + đường dẫn HDFS."""
import os
import sys

import pyspark
from pyspark.sql import SparkSession

# Dùng đúng python của venv cho cả driver và worker
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
# HDFS trong Docker chạy bằng user root
os.environ.setdefault("HADOOP_USER_NAME", "root")

SPARK_VERSION = pyspark.__version__
KAFKA_PACKAGE = f"org.apache.spark:spark-sql-kafka-0-10_2.13:{SPARK_VERSION}"

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "credit-card-transactions")

HDFS_URL = os.getenv("HDFS_URL", "hdfs://localhost:9000")
BASE = f"{HDFS_URL}/credit_card"
RATE_PATH = f"{BASE}/exchange_rate"
TRANSACTIONS_PATH = f"{BASE}/transactions"
REJECTED_PATH = f"{BASE}/rejected"
REPORTS_PATH = f"{BASE}/reports"
CHECKPOINT_PATH = f"{BASE}/_checkpoints/streaming_job"


def build_spark(app_name: str, with_kafka: bool = False) -> SparkSession:
    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.hadoop.fs.defaultFS", HDFS_URL)
        # client kết nối datanode bằng hostname (đã map trong file hosts)
        .config("spark.hadoop.dfs.client.use.datanode.hostname", "true")
        # cụm chỉ có 1 datanode: replication mặc định 3 sẽ làm mọi file bị under-replicated
        .config("spark.hadoop.dfs.replication", "1")
        .config("spark.sql.session.timeZone", "Asia/Ho_Chi_Minh")
        .config("spark.sql.shuffle.partitions", "4")
        # Spark 4 bật ANSI mặc định: dữ liệu bẩn sẽ làm job crash. Tắt để giá trị lỗi thành NULL, rồi tự lọc.
        .config("spark.sql.ansi.enabled", "false")
    )
    if with_kafka:
        builder = builder.config("spark.jars.packages", KAFKA_PACKAGE)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
