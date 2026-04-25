from pydantic_settings import BaseSettings

class Settings(BaseSettings):
    clickhouse_host: str = "clickhouse"
    clickhouse_port: int = 8123
    clickhouse_user: str = "default"
    clickhouse_password: str = "clickhouse"
    clickhouse_database: str = "bionicpro"
    clickhouse_datamart_table: str = "reports_datamart"
    s3_endpoint: str = "http://minio:9000"
    s3_access_key: str = "minioadmin"
    s3_secret_key: str = "minioadmin"
    s3_bucket: str = "reports"
    cdn_base_url: str = "http://localhost:8082/reports"  # URL Nginx

    class Config:
        env_file = ".env"

settings = Settings()