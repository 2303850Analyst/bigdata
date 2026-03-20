from datetime import datetime
from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2025, 11, 20),
    'retries': 0
}

with DAG(
    dag_id='super_dag',
    default_args=default_args,
    schedule=None,
    catchup=False,
    tags=['spark', 'practice']
) as dag:

    spark_task = BashOperator(
        task_id='execute_spark',
        bash_command='spark-submit --master local[*] /opt/airflow/dags/spark_job.py' 
    )

    spark_task
