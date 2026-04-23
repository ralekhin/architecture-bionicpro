from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.clickhouse.operators.clickhouse import ClickHouseOperator
from airflow.operators.python import PythonOperator
from airflow.hooks.base import BaseHook
import clickhouse_connect
import pandas as pd
import boto3
from botocore.exceptions import ClientError

# Параметры по умолчанию
default_args = {
    'owner': 'bionicpro',
    'depends_on_past': False,
    'start_date': datetime(2025, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Константы
CH_TELEMETRY_TABLE = 'raw_telemetry'  # исходная таблица с сырыми данными телеметрии
CH_DATAMART_TABLE = 'reports_datamart'
PG_CRM_TABLE = 'crm_clients'  # таблица клиентов в PostgreSQL

def fetch_crm_data(**context):
    """Извлечение данных клиентов из PostgreSQL и передача в XCom."""
    pg_hook = BaseHook.get_connection('crm_postgres')
    conn = pg_hook.get_uri()
    df = pd.read_sql(f"SELECT user_id, user_name, email, prosthesis_id, prosthesis_model FROM {PG_CRM_TABLE}", conn)
    # Сохраняем как JSON в XCom
    context['ti'].xcom_push(key='crm_data', value=df.to_json(orient='records'))

def fetch_telemetry_agg(**context):
    """Агрегация телеметрии из ClickHouse и передача в XCom."""
    ch_hook = BaseHook.get_connection('clickhouse_default')
    client = clickhouse_connect.get_client(
        host=ch_hook.host,
        port=ch_hook.port,
        username=ch_hook.login,
        password=ch_hook.password,
        database=ch_hook.schema
    )
    query = f"""
    SELECT
        user_id,
        prosthesis_id,
        max(event_time) as last_activity,
        count(*) as total_movements,
        avg(response_time_ms) as avg_response_time_ms,
        avg(battery_level) as battery_avg_level,
        sum(usage_seconds) / 3600 as total_usage_hours,
        countIf(event_type = 'calibration') as calibration_count,
        toDate(max(event_time)) as report_date
    FROM {CH_TELEMETRY_TABLE}
    WHERE event_time >= now() - INTERVAL 1 DAY
    GROUP BY user_id, prosthesis_id
    """
    result = client.query_df(query)
    context['ti'].xcom_push(key='telemetry_agg', value=result.to_json(orient='records'))

def merge_and_load(**context):
    """Объединение CRM и агрегированной телеметрии, загрузка в витрину ClickHouse."""
    ti = context['ti']
    crm_json = ti.xcom_pull(key='crm_data', task_ids='extract_crm_data')
    telemetry_json = ti.xcom_pull(key='telemetry_agg', task_ids='aggregate_telemetry')

    crm_df = pd.read_json(crm_json)
    telemetry_df = pd.read_json(telemetry_json)

    if telemetry_df.empty:
        print("No telemetry data for the last day, skipping.")
        return

    # Объединение данных
    merged = pd.merge(crm_df, telemetry_df, on=['user_id', 'prosthesis_id'], how='inner')
    merged['report_date'] = pd.to_datetime(merged['report_date']).dt.date

    # Подключение к ClickHouse и вставка данных
    ch_hook = BaseHook.get_connection('clickhouse_default')
    client = clickhouse_connect.get_client(
        host=ch_hook.host,
        port=ch_hook.port,
        username=ch_hook.login,
        password=ch_hook.password,
        database=ch_hook.schema
    )
    # Очищаем данные за текущий день, чтобы перезаписать
    client.command(f"ALTER TABLE {CH_DATAMART_TABLE} DELETE WHERE report_date = today()")
    client.insert_df(CH_DATAMART_TABLE, merged)

def invalidate_s3_cache(**context):
    s3 = boto3.client(
        's3',
        endpoint_url='http://minio:9000',
        aws_access_key_id='minioadmin',
        aws_secret_access_key='minioadmin',
        region_name='us-east-1'
    )
    bucket = 'reports'
    # Получаем список всех объектов с префиксами (папки пользователей)
    paginator = s3.get_paginator('list_objects_v2')
    pages = paginator.paginate(Bucket=bucket)
    objects_to_delete = []
    for page in pages:
        if 'Contents' not in page:
            continue
        for obj in page['Contents']:
            if obj['Key'].endswith('/latest.json'):
                objects_to_delete.append({'Key': obj['Key']})
    if objects_to_delete:
        s3.delete_objects(Bucket=bucket, Delete={'Objects': objects_to_delete})
        print(f"Deleted {len(objects_to_delete)} cache files")
    else:
        print("No cache files to delete")

with DAG(
    'reports_etl',
    default_args=default_args,
    description='ETL for BionicPRO reports datamart',
    schedule_interval='0 3 * * *',  # каждый день в 03:00
    catchup=False,
    tags=['bionicpro', 'reports'],
) as dag:

    # 1. Извлечение клиентов из CRM (PostgreSQL)
    extract_crm = PythonOperator(
        task_id='extract_crm_data',
        python_callable=fetch_crm_data,
    )

    # 2. Агрегация телеметрии за последние сутки (ClickHouse)
    aggregate_telemetry = PythonOperator(
        task_id='aggregate_telemetry',
        python_callable=fetch_telemetry_agg,
    )

    # 3. Создание таблицы витрины (если не существует)
    create_datamart = ClickHouseOperator(
        task_id='create_datamart_if_not_exists',
        clickhouse_conn_id='clickhouse_default',
        sql=f"""
        CREATE TABLE IF NOT EXISTS {CH_DATAMART_TABLE} (
            user_id String,
            user_name String,
            email String,
            prosthesis_id String,
            prosthesis_model String,
            last_activity DateTime,
            total_movements UInt64,
            avg_response_time_ms Float32,
            battery_avg_level Float32,
            total_usage_hours Float32,
            calibration_count UInt32,
            report_date Date
        ) ENGINE = MergeTree()
        PARTITION BY toYYYYMM(report_date)
        ORDER BY (user_id, prosthesis_id, report_date)
        """,
    )

    # 4. Объединение и загрузка в витрину
    load_datamart = PythonOperator(
        task_id='merge_and_load',
        python_callable=merge_and_load,
    )

    invalidate_cache = PythonOperator(
        task_id='invalidate_s3_cache',
        python_callable=invalidate_s3_cache,
    )

    # Порядок выполнения
    extract_crm >> aggregate_telemetry >> create_datamart >> load_datamart >> invalidate_cache
