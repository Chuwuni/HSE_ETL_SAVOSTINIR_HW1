from airflow import DAG
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from datetime import datetime, timedelta

with DAG(
    dag_id='dag_extract_xml',
    schedule=timedelta(minutes=10),
    start_date=datetime(2026, 1, 1),
    catchup=False,
) as dag:
    select_task = SQLExecuteQueryOperator(
        task_id="extract_xml_task",
        conn_id="postgres",
        sql="""
        create table extract_data.extracted_data_xml as
        WITH xml_data AS (
        SELECT xml_data FROM extract_data.xml_content
        )
        SELECT 
        (xpath('/food/name/text()', food_node))[1]::text AS name,
        (xpath('/food/mfr/text()', food_node))[1]::text AS mfr,
        (xpath('/food/serving/@units', food_node))[1]::text AS serving_units,
        (xpath('/food/serving/text()', food_node))[1]::text::numeric AS serving,
        (xpath('/food/calories/@total', food_node))[1]::text::numeric AS calories_total,
        (xpath('/food/calories/@fat', food_node))[1]::text::numeric AS calories_fat,
        (xpath('/food/total-fat/text()', food_node))[1]::text::numeric AS total_fat,
        (xpath('/food/saturated-fat/text()', food_node))[1]::text::numeric AS saturated_fat,
        (xpath('/food/cholesterol/text()', food_node))[1]::text::numeric AS cholesterol,
        (xpath('/food/sodium/text()', food_node))[1]::text::numeric AS sodium,
        (xpath('/food/carb/text()', food_node))[1]::text::numeric AS carb,
        (xpath('/food/fiber/text()', food_node))[1]::text::numeric AS fiber,
        (xpath('/food/protein/text()', food_node))[1]::text::numeric AS protein,
        (xpath('/food/vitamins/a/text()', food_node))[1]::text::numeric AS vitamin_a,
        (xpath('/food/vitamins/c/text()', food_node))[1]::text::numeric AS vitamin_c,
        (xpath('/food/minerals/ca/text()', food_node))[1]::text::numeric AS mineral_ca,
        (xpath('/food/minerals/fe/text()', food_node))[1]::text::numeric AS mineral_fe
        FROM xml_data, unnest(xpath('/nutrition/food', xml_data)) AS food_node;
        """
    )
