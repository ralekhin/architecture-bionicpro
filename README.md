## ЗАПУСК

1. Выполните `docker-compose up -d`
2. Доступные интерфейсы:
   - Фронтенд: http://localhost:3000
   - Keycloak Admin: http://localhost:8080 (admin/admin)
   - MinIO Console: http://localhost:9001 (minioadmin/minioadmin)
   - Airflow: http://localhost:8081 (admin/admin)
   - Nginx CDN: http://localhost:8082

## СКРИНШОТЫ

### docker-compose up

![docker-compose-up.png](screenshot/docker-compose-up.png)

### Keycloak PKCE

![keycloak_pkce.png](screenshot/keycloak_pkce.png)

### Keycloak OTP

![keycloak_otp.png](screenshot/keycloak_otp.png)

### Keycloak LDAP

![keycloak_ldap.png](screenshot/keycloak_ldap.png)

### Yandex ID Button

![yandexidbutton.png](screenshot/yandexidbutton.png)

### Airflow

![airflow.png](screenshot/airflow.png)

### Clickhouse

![clickhouse.png](screenshot/clickhouse.png)

### Minio

![minio.png](screenshot/minio.png)

### CDN

![cdn.png](screenshot/cdn.png)

### Cache invalidation

![cache.png](screenshot/cache.png)

### CDC

![cdc.png](screenshot/cdc.png)

## Задание 1. Повышение безопасности системы

| Ожидаемый результат                | Реализация                                                                                                                                            |
|------------------------------------|-------------------------------------------------------------------------------------------------------------------------------------------------------|
| **Диаграмма архитектуры**          | [c4.drawio](diagrams/c4.drawio)                                                                                                                       |
| **Реализация PKCE flow**           | Фронтенд: [auth.ts](frontend/src/auth.ts)<br>Keycloak: [keycloak-results-export.json](keycloak/keycloak-results-export.json)                          |
| **Бэкенд‑сервис `bionicpro-auth`** | [bionicpro-auth](bionicpro-auth) – FastAPI‑сервис, обменивающий код на токены, управляющий сессиями и проксирующий запросы. Хранение токенов в Redis. |
| **Фронтенд с сессиями**            | Убран прямой вызов Keycloak. Используется `axios` с `withCredentials: true`. Сессионная cookie (`session_id`) передаётся автоматически.               |
| **Экспорт realm Keycloak**         | [keycloak-results-export.json](keycloak/keycloak-results-export.json) – содержит настройки PKCE, OTP, LDAP‑федерацию и Яндекс ID.                     |
| **Яндекс ID OAuth 2.0**            | Настроен Identity Provider в Keycloak                                                                                                                 |

---

## Задание 2. Разработка сервиса отчётов

| Ожидаемый результат       | Реализация                                            |
|---------------------------|-------------------------------------------------------|
| **Диаграмма архитектуры** | [reports.drawio](diagrams/reports.drawio)             |
| **Airflow DAG**           | [reports_etl_dag.py](airflow/dags/reports_etl_dag.py) |
| **API для отчётов**       | [reports-api](reports-api)                            |

---

## Задание 3. Снижение нагрузки на базу данных

| Ожидаемый результат           | Реализация                                                                                                                                                                |
|-------------------------------|---------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| **Взаимодействие с S3 и CDN** | [main.py](reports-api/main.py) – при запросе проверяет наличие файла `latest.json` в MinIO. Если отсутствует – генерирует из ClickHouse, сохраняет в S3 и возвращает URL. |
| **Конфигурация Nginx (CDN)**  | [nginx.conf](nginx-cdn/nginx.conf) – кеширующий прокси перед MinIO (порт 8082).                                                                                           |
| **Nginx в docker-compose**    | Сервис `nginx-cdn` добавлен в `docker-compose.yaml`.                                                                                                                      |
| **Обновление кеша**           | DAG Airflow (`invalidate_s3_cache`) после обновления витрины удаляет все `latest.json` из S3, заставляя сервис перегенерировать отчёты.                                   |

---

## Задание 4. Повышение оперативности и стабильности CRM

| Ожидаемый результат           | Реализация                                                                                                                                                                                                                                            |
|-------------------------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| **Kafka и Kafka Connect**     | Добавлены сервисы `kafka` и `kafka-connect` в `docker-compose.yaml`.                                                                                                                                                                                  |
| **Debezium коннектор**        | [crm-connector.json](debezium/crm-connector.json)                                                                                                                                                                                                     |
| **Приём данных в ClickHouse** | [02_create_cdc_tables.sql](clickhouse/init/02_create_cdc_tables.sql) – создаёт Kafka‑таблицу, таблицу‑хранилище с движком `ReplacingMergeTree` и материализованное представление `crm_cdc.crm_clients_mv`.                                            |
| **Витрина для отчётности**    | В том же скрипте создаётся таблица `crm_cdc.reports_datamart_v2`, которая в реальном времени объединяет актуальные CRM‑данные (`crm_cdc.crm_clients`) с агрегированной телеметрией (`bionicpro.raw_telemetry`). API отчётов переведён на эту витрину. |
