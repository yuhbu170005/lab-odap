from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

PROJECT_DIR = "/opt/airflow/project"

default_args = {
    "owner": "data_team",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="credit_card_daily_pipeline",
    default_args=default_args,
    description="Tu dong cap nhat ty gia va tong hop bao cao Merchant moi ngay",
    schedule="@daily", #schedule=timedelta(seconds=30),  # Chỉnh số giây tại đây (vd: 30 giây chạy 1 lần)
    start_date=datetime(2026, 1, 1),
    catchup=False,
    #max_active_runs=1,  # Không cho chạy chồng nếu lượt trước chưa xong
    tags=["credit_card", "spark", "hdfs"],
) as dag:

    fetch_rate = BashOperator(
        task_id="fetch_exchange_rate",
        bash_command=f"cd {PROJECT_DIR} && python spark_jobs/fetch_exchange_rate.py",
    )

    run_report = BashOperator(
        task_id="run_daily_report",
        bash_command=f"cd {PROJECT_DIR} && python spark_jobs/daily_report.py",
    )

    fetch_rate >> run_report
