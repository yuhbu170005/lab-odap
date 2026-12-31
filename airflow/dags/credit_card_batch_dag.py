import logging
import os
import sys
from datetime import timedelta

import pendulum
import requests
from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.sensors.python import PythonSensor
from kafka import KafkaConsumer, TopicPartition

PROJECT_DIR = "/opt/airflow/project"
SPARK_JOBS_DIR = f"{PROJECT_DIR}/spark_jobs"
if SPARK_JOBS_DIR not in sys.path:
    sys.path.insert(0, SPARK_JOBS_DIR)

from app_config_db import update_analysis_config
from streaming_progress_db import get_streaming_progress, has_reached_target_offsets

VIETNAM_TZ = "Asia/Ho_Chi_Minh"
START_DATE = pendulum.datetime(2026, 1, 1, tz=VIETNAM_TZ)
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "credit-card-transactions")
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
TARGET_OFFSETS_XCOM_KEY = "target_end_offsets"
logger = logging.getLogger(__name__)


def telegram_failure_callback(context) -> None:
    token = os.getenv("TELEGRAM_BOT_TOKEN")
    chat_id = os.getenv("TELEGRAM_CHAT_ID")
    if not token or not chat_id:
        raise RuntimeError(
            "Airflow task failed but Telegram is not configured; "
            "set TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID"
        )

    task_instance = context["task_instance"]
    dag_run = context.get("dag_run")
    run_id = dag_run.run_id if dag_run else "unknown"
    message = (
        "Airflow task failed\n"
        f"DAG: {task_instance.dag_id}\n"
        f"Task: {task_instance.task_id}\n"
        f"Run: {run_id}\n"
        f"Log: {task_instance.log_url}"
    )
    try:
        response = requests.post(
            f"https://api.telegram.org/bot{token}/sendMessage",
            json={"chat_id": chat_id, "text": message, "disable_web_page_preview": True},
            timeout=(5, 15),
        )
    except requests.RequestException as error:
        raise RuntimeError(f"Telegram alert request failed ({type(error).__name__})") from None
    if not 200 <= response.status_code < 300:
        raise RuntimeError(f"Telegram alert returned HTTP {response.status_code}")
    try:
        result = response.json()
    except ValueError:
        raise RuntimeError("Telegram alert returned a non-JSON response") from None
    if result.get("ok") is not True:
        raise RuntimeError("Telegram rejected the Airflow failure alert")


def get_topic_end_offsets() -> dict[str, int]:
    consumer = KafkaConsumer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        enable_auto_commit=False,
        request_timeout_ms=10000,
    )
    try:
        partition_ids = consumer.partitions_for_topic(KAFKA_TOPIC)
        if not partition_ids:
            raise RuntimeError(f"Kafka topic has no available partitions: {KAFKA_TOPIC}")
        partitions = [TopicPartition(KAFKA_TOPIC, partition) for partition in partition_ids]
        end_offsets = consumer.end_offsets(partitions, timeout_ms=10000)
        return {str(tp.partition): int(offset) for tp, offset in end_offsets.items()}
    finally:
        consumer.close()


def wait_for_silver_target(**context) -> bool:
    task_instance = context["ti"]
    target_offsets = task_instance.xcom_pull(
        task_ids="check_silver_readiness",
        key=TARGET_OFFSETS_XCOM_KEY,
    )
    if target_offsets is None:
        target_offsets = get_topic_end_offsets()
        task_instance.xcom_push(key=TARGET_OFFSETS_XCOM_KEY, value=target_offsets)
        logger.info("Captured fixed Kafka end-offset target: %s", target_offsets)

    processed_offsets = get_streaming_progress(KAFKA_TOPIC)
    target = {int(partition): int(offset) for partition, offset in target_offsets.items()}
    ready = has_reached_target_offsets(processed_offsets, target)
    if not ready:
        logger.info(
            "Waiting for Silver: processed inclusive offsets=%s, target exclusive end offsets=%s",
            processed_offsets,
            target,
        )
    return ready


def save_analysis_config(**context) -> None:
    params = context["params"]
    saved = update_analysis_config(
        {
            "burst_window_minutes": params["burst_window_minutes"],
            "burst_min_transactions": params["burst_min_transactions"],
            "large_amount_percentile": params["large_amount_percentile"],
        },
        updated_by="airflow",
    )
    context["ti"].log.info("Updated app_config thresholds: %s", saved)


default_args = {
    "owner": "data_team",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
    "on_failure_callback": telegram_failure_callback,
}

with DAG(
    dag_id="credit_card_exchange_rate_hourly",
    default_args=default_args,
    description="Cập nhật tỷ giá USD/VND mỗi giờ theo giờ Việt Nam",
    schedule="0 * * * *",
    start_date=START_DATE,
    catchup=False,
    max_active_runs=1,
    tags=["credit_card", "exchange_rate"],
) as exchange_rate_dag:
    fetch_exchange_rate = BashOperator(
        task_id="fetch_exchange_rate",
        bash_command=f"cd {PROJECT_DIR} && python spark_jobs/fetch_exchange_rate.py",
    )

with DAG(
    dag_id="credit_card_daily_pipeline",
    default_args=default_args,
    description="Đợi dữ liệu, đối soát rồi chốt báo cáo và compact Silver",
    schedule="5 0 * * *",
    start_date=START_DATE,
    catchup=False,
    max_active_runs=1,
    tags=["credit_card", "spark", "hdfs"],
) as daily_report_dag:
    check_readiness = PythonSensor(
        task_id="check_silver_readiness",
        python_callable=wait_for_silver_target,
        mode="reschedule",
        poke_interval=15,
        timeout=30 * 60,
    )

    reconcile = BashOperator(
        task_id="reconcile_source_and_silver",
        bash_command=f"cd {PROJECT_DIR} && python spark_jobs/reconcile.py",
        env={
            "TARGET_END_OFFSETS":
                "{{ ti.xcom_pull(task_ids='check_silver_readiness', key='target_end_offsets') | tojson }}"
        },
        append_env=True,
    )

    run_daily_report = BashOperator(
        task_id="run_daily_report",
        bash_command=f"cd {PROJECT_DIR} && python spark_jobs/daily_report.py",
    )

    compact_silver = BashOperator(
        task_id="compact_silver",
        bash_command=f"cd {PROJECT_DIR} && python spark_jobs/compact_silver.py",
    )

    check_readiness >> reconcile >> run_daily_report >> compact_silver

with DAG(
    dag_id="update_analysis_config",
    default_args=default_args,
    description="Admin cập nhật ngưỡng phân tích qua form Trigger DAG",
    schedule=None,
    start_date=START_DATE,
    catchup=False,
    max_active_runs=1,
    params={
        "burst_window_minutes": Param(
            10,
            type="integer",
            minimum=1,
            description="Cửa sổ phát hiện giao dịch liên tiếp, đơn vị phút",
        ),
        "burst_min_transactions": Param(
            3,
            type="integer",
            minimum=2,
            description="Số giao dịch tối thiểu để đánh dấu burst",
        ),
        "large_amount_percentile": Param(
            0.95,
            type="number",
            exclusiveMinimum=0,
            exclusiveMaximum=1,
            description="Phân vị ngưỡng giao dịch mua giá trị lớn (0–1)",
        ),
    },
    tags=["credit_card", "admin", "configuration"],
) as analysis_config_dag:
    update_config = PythonOperator(
        task_id="save_analysis_thresholds",
        python_callable=save_analysis_config,
    )
