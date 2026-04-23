from pydantic_settings import BaseSettings

class Settings(BaseSettings):
    keycloak_url: str = "http://keycloak:8080"
    realm: str = "reports-realm"
    client_id: str = "reports-frontend"
    redis_url: str = "redis://redis:6379"
    frontend_url: str = "http://localhost:3000"
    reports_api_url: str = "http://reports-api:8000"

    class Config:
        env_file = ".env"

settings = Settings()