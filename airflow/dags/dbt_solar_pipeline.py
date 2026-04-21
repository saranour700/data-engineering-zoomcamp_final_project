from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

default_args = {
    'owner': 'sara',
    'depends_on_past': False,
    'start_date': datetime(2026, 4, 21),
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

DBT_PATH = '/home/airflow/.local/bin/dbt'

with DAG(
    dag_id='dbt_solar_pipeline',
    default_args=default_args,
    schedule_interval='*/10 * * * *',
    catchup=False,
    tags=['dbt', 'solar'],
) as dag:

    run_dbt_silver = BashOperator(
        task_id='run_dbt_silver',
        bash_command=f'{DBT_PATH} run --select silver --project-dir /opt/airflow/dbt',
    )

    run_dbt_gold = BashOperator(
        task_id='run_dbt_gold',
        bash_command=f'{DBT_PATH} run --select gold --project-dir /opt/airflow/dbt',
    )

    run_dbt_silver >> run_dbt_gold
