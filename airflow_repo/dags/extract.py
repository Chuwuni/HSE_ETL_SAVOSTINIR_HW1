from airflow import DAG
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from datetime import datetime, timedelta

with DAG(
    dag_id='dag_extract_json',
    schedule=timedelta(minutes=10),
    start_date=datetime(2026, 1, 1),
    catchup=False,
) as dag:
    select_task = SQLExecuteQueryOperator(
        task_id="extract_task",
        conn_id="postgres",
        sql="""
        create table extract_data.extracted_data as
        SELECT
            post.value->>'name' as name,
            post.value->>'species' as species,
            post.value->>'favFoods' as favFoods,
            post.value->>'birthYear' as birthYear,
            post.value->>'photo' as photo
        FROM extract_data.json_content,
             jsonb_array_elements(json_data->'pets') as post(value)
        """
    )
