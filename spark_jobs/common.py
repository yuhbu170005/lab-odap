"""Cấu hình dùng chung cho các Spark job: SparkSession + đường dẫn HDFS."""
import os
import sys

import pyspark
from pyspark.sql import DataFrame, SparkSession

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
BRONZE_PATH = f"{BASE}/bronze"
TRANSACTIONS_PATH = f"{BASE}/transactions"
REJECTED_PATH = f"{BASE}/rejected"
REPORTS_PATH = f"{BASE}/reports"
# Xóa checkpoint Bronze thì phải xóa cả BRONZE_PATH: thư mục này chứa _spark_metadata ghi nhớ batch đã
# commit, nếu còn sót lại Spark sẽ bỏ qua các batch mới có cùng số thứ tự.
BRONZE_CHECKPOINT = f"{BASE}/_checkpoints/bronze"
SILVER_CHECKPOINT = f"{BASE}/_checkpoints/silver"

STREAM_TRIGGER_SECONDS = int(os.getenv("STREAM_TRIGGER_SECONDS", "5"))

# escape='"': dấu ngoặc kép trong Raw_Value được ghi thành "" (chuẩn CSV mà Power BI đọc được)
CSV_OPTIONS = {"header": True, "escape": '"'}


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


def hdfs_glob(spark: SparkSession, pattern: str) -> bool:
    """True nếu có ít nhất 1 file/thư mục khớp pattern trên HDFS. Lỗi kết nối HDFS vẫn được ném ra."""
    path = spark._jvm.org.apache.hadoop.fs.Path(pattern)
    fs = path.getFileSystem(spark._jsc.hadoopConfiguration())
    return bool(fs.globStatus(path))


def hdfs_mkdirs(spark: SparkSession, directory: str) -> None:
    path = spark._jvm.org.apache.hadoop.fs.Path(directory)
    path.getFileSystem(spark._jsc.hadoopConfiguration()).mkdirs(path)


PROCESS_DATE_PARTITION_COL = "process_date"


def silver_partition_path(base_path: str, process_date: str) -> str:
    """Đường dẫn thư mục partition Hive-style theo ngày xử lý (YYYY-MM-DD, giờ Việt Nam)."""
    return f"{base_path}/{PROCESS_DATE_PARTITION_COL}={process_date}"


def has_data(spark: SparkSession, directory: str) -> bool:
    """True nếu có file dữ liệu thực sự (phẳng hoặc trong thư mục partition), bỏ qua _temporary/_SUCCESS."""
    for pattern in (f"{directory}/[^_.]*", f"{directory}/{PROCESS_DATE_PARTITION_COL}=*/[^_.]*"):
        path = spark._jvm.org.apache.hadoop.fs.Path(pattern)
        statuses = path.getFileSystem(spark._jsc.hadoopConfiguration()).globStatus(path)
        if statuses and any(s.isFile() for s in statuses):
            return True
    return False


def read_csv(spark: SparkSession, path: str) -> DataFrame:
    """Read flat and partitioned CSV files without inferring numeric types or partition columns."""
    return (spark.read.options(**CSV_OPTIONS)
            .option("multiLine", True)
            .option("recursiveFileLookup", True)
            .csv(path))
