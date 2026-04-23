-- Создание базы данных (если не default)
CREATE DATABASE IF NOT EXISTS bionicpro;

-- Таблица сырых данных телеметрии
CREATE TABLE IF NOT EXISTS bionicpro.raw_telemetry (
    event_time      DateTime,
    user_id         String,
    prosthesis_id   String,
    event_type      String,          -- 'movement', 'calibration', 'battery_check', etc.
    response_time_ms Nullable(Float32),
    battery_level   Nullable(Float32),
    usage_seconds   Nullable(Float32)
) ENGINE = MergeTree()
PARTITION BY toYYYYMM(event_time)
ORDER BY (user_id, prosthesis_id, event_time)
SETTINGS index_granularity = 8192;

-- Вставка тестовых данных за последние сутки (чтобы DAG что-то нашёл)
INSERT INTO bionicpro.raw_telemetry
SELECT
    now() - INTERVAL rand() % 86400 SECOND as event_time,
    ['user1', 'user2', 'prothetic1', 'french.user1'][toInt32(rand()*4)+1] as user_id,
    ['PROS-001', 'PROS-002', 'PROS-003'][toInt32(rand()*3)+1] as prosthesis_id,
    ['movement', 'movement', 'calibration', 'battery_check'][toInt32(rand()*4)+1] as event_type,
    if(event_type = 'movement', rand()*200 + 50, NULL) as response_time_ms,
    if(event_type = 'battery_check', rand()*100, NULL) as battery_level,
    if(event_type = 'movement', rand()*5 + 1, NULL) as usage_seconds
FROM numbers(10000);