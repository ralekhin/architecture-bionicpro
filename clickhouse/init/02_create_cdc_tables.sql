-- База данных для CDC данных
CREATE DATABASE IF NOT EXISTS crm_cdc;

-- 1. Таблица-движок Kafka для чтения топика
CREATE TABLE IF NOT EXISTS crm_cdc.crm_clients_queue (
    user_id String,
    user_name String,
    email String,
    prosthesis_id String,
    prosthesis_model String,
    created_at String,
    __op String,
    __deleted String
) ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:29092',
    kafka_topic_list = 'crm.public.crm_clients',
    kafka_group_name = 'clickhouse_crm_consumer',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 1;

-- 2. Таблица для хранения данных (ReplacingMergeTree)
CREATE TABLE IF NOT EXISTS crm_cdc.crm_clients (
    user_id String,
    user_name String,
    email String,
    prosthesis_id String,
    prosthesis_model String,
    created_at DateTime,
    __op String,
    __deleted UInt8 DEFAULT 0,
    sign Int8 DEFAULT 1,
    version DateTime DEFAULT now()
) ENGINE = ReplacingMergeTree(version)
ORDER BY user_id;

-- 3. Материализованное представление для переноса данных
CREATE MATERIALIZED VIEW IF NOT EXISTS crm_cdc.crm_clients_mv TO crm_cdc.crm_clients AS
SELECT
    user_id,
    user_name,
    email,
    prosthesis_id,
    prosthesis_model,
    toDateTime(created_at) AS created_at,
    __op,
    if(__deleted = 'true', 1, 0) AS __deleted,
    if(__op = 'd', -1, 1) AS sign,
    now() AS version
FROM crm_cdc.crm_clients_queue
WHERE user_id != '';

-- 4. Витрина данных для отчётов
CREATE TABLE IF NOT EXISTS crm_cdc.reports_datamart_v2 (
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
ORDER BY (user_id, prosthesis_id, report_date);