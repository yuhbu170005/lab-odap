from datetime import timedelta

import pendulum

from airflow import DAG
from airflow.operators.bash import BashOperator

PROJECT_DIR = "/opt/airflow/project"
VIETNAM_TZ = "Asia/Ho_Chi_Minh"
START_DATE = pendulum.datetime(2026, 1, 1, tz=VIETNAM_TZ)

default_args = {
    "owner": "data_team",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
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
    description="Tổng hợp báo cáo Merchant và fraud sau nửa đêm theo giờ Việt Nam",
    schedule="5 0 * * *",
    start_date=START_DATE,
    catchup=False,
    max_active_runs=1,
    tags=["credit_card", "spark", "hdfs"],
) as daily_report_dag:
    run_daily_report = BashOperator(
        task_id="run_daily_report",
        bash_command=f"cd {PROJECT_DIR} && python spark_jobs/daily_report.py",
    )
