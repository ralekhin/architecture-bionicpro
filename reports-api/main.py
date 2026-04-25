import json
import boto3
from botocore.exceptions import ClientError
from fastapi import FastAPI, HTTPException, Header
from fastapi.responses import JSONResponse
import clickhouse_connect
from config import settings

app = FastAPI(title="BionicPRO Reports API")

# Клиент ClickHouse
ch_client = clickhouse_connect.get_client(
    host=settings.clickhouse_host,
    port=settings.clickhouse_port,
    username=settings.clickhouse_user,
    password=settings.clickhouse_password,
    database=settings.clickhouse_database
)

# Клиент S3 (MinIO)
s3_client = boto3.client(
    's3',
    endpoint_url=settings.s3_endpoint,
    aws_access_key_id=settings.s3_access_key,
    aws_secret_access_key=settings.s3_secret_key,
    region_name='us-east-1'
)

def generate_report_from_ch(user_id: str) -> dict:
    """Извлекает данные из новой витрины crm_cdc.reports_datamart_v2."""
    query = f"""
    SELECT
        user_id,
        user_name,
        email,
        prosthesis_id,
        prosthesis_model,
        last_activity,
        total_movements,
        avg_response_time_ms,
        battery_avg_level,
        total_usage_hours,
        calibration_count,
        report_date
    FROM {settings.clickhouse_datamart_table}
    WHERE user_id = %(user_id)s
    ORDER BY report_date DESC
    LIMIT 1
    """
    result = ch_client.query(query, parameters={"user_id": user_id})
    if not result.result_rows:
        raise HTTPException(status_code=404, detail="Report not found")
    columns = result.column_names
    row = result.result_rows[0]
    report = dict(zip(columns, row))
    if report.get("last_activity"):
        report["last_activity"] = report["last_activity"].isoformat()
    if report.get("report_date"):
        report["report_date"] = report["report_date"].isoformat()
    return report

@app.get("/reports")
async def get_report(x_user_id: str = Header(..., alias="X-User-ID")):
    object_key = f"{x_user_id}/latest.json"
    report_url = f"{settings.cdn_base_url}/{object_key}"

    # 1. Проверяем наличие в S3
    try:
        s3_client.head_object(Bucket=settings.s3_bucket, Key=object_key)
        # Файл есть — сразу возвращаем ссылку
        return JSONResponse(content={"url": report_url})
    except ClientError as e:
        if e.response['Error']['Code'] != '404':
            raise HTTPException(status_code=500, detail="S3 error")
        # Файла нет — генерируем
        pass

    # 2. Генерация отчёта из ClickHouse
    try:
        report = generate_report_from_ch(x_user_id)
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"ClickHouse error: {str(e)}")

    # 3. Сохраняем в S3
    try:
        s3_client.put_object(
            Bucket=settings.s3_bucket,
            Key=object_key,
            Body=json.dumps(report, indent=2),
            ContentType='application/json'
        )
    except Exception as e:
        # Логируем ошибку, но продолжаем — отдадим сгенерированный отчёт
        print(f"Failed to save to S3: {e}")

    # 4. Возвращаем ссылку
    return JSONResponse(content={"url": report_url})

@app.get("/health")
async def health():
    return {"status": "ok"}
