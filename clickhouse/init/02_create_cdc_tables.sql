CREATE DATABASE IF NOT EXISTS crm_cdc;

-- 1. Таблица-движок Kafka для чтения топика
DROP TABLE IF EXISTS crm_cdc.crm_clients_queue SYNC;
CREATE TABLE crm_cdc.crm_clients_queue (
    user_id String,
    user_name String,
    email String,
    prosthesis_id String,
    prosthesis_model String,
    created_at Int64,
    __deleted String
) ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:29092',
    kafka_topic_list = 'crm.public.crm_clients',
    kafka_group_name = 'clickhouse_crm_consumer',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 1,
    kafka_skip_broken_messages = 1000;

-- 2. Таблица для хранения данных
DROP TABLE IF EXISTS crm_cdc.crm_clients SYNC;
CREATE TABLE crm_cdc.crm_clients (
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
    toDateTime(created_at / 1000000) AS created_at,
    'c' AS __op,
    0 AS __deleted,
    1 AS sign,
    now() AS version
FROM crm_cdc.crm_clients_queue
WHERE user_id != '';

-- 4. Витрина данных для отчётов
DROP TABLE IF EXISTS crm_cdc.reports_datamart_v2 SYNC;
CREATE TABLE IF NOT EXISTS crm_cdc.reports_datamart_v2
ENGINE = MergeTree()
ORDER BY (user_id, prosthesis_id, report_date)
PARTITION BY toYYYYMM(report_date)
AS
SELECT
    c.user_id,
    c.user_name,
    c.email,
    c.prosthesis_id,
    c.prosthesis_model,
    t.last_activity,
    t.total_movements,
    t.avg_response_time_ms,
    t.battery_avg_level,
    t.total_usage_hours,
    t.calibration_count,
    t.report_date
FROM (
    SELECT * FROM crm_cdc.crm_clients FINAL
) AS c
LEFT JOIN (
    SELECT
        user_id,
        prosthesis_id,
        max(event_time) AS last_activity,
        count() AS total_movements,
        avg(response_time_ms) AS avg_response_time_ms,
        avg(battery_level) AS battery_avg_level,
        sum(usage_seconds) / 3600 AS total_usage_hours,
        countIf(event_type = 'calibration') AS calibration_count,
        toDate(max(event_time)) AS report_date
    FROM bionicpro.raw_telemetry
    GROUP BY user_id, prosthesis_id
) AS t ON c.user_id = t.user_id AND c.prosthesis_id = t.prosthesis_id
WHERE c.__deleted = 0;