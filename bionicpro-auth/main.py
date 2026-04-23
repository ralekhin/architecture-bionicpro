import secrets
import httpx
from fastapi import FastAPI, Request, Response, HTTPException, Cookie
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
import redis.asyncio as redis
from config import settings

app = FastAPI(title="BionicPRO Auth BFF")

app.add_middleware(
    CORSMiddleware,
    allow_origins=[settings.frontend_url],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

redis_client = redis.from_url(settings.redis_url, decode_responses=True)


class TokenRequest(BaseModel):
    code: str
    redirect_uri: str
    code_verifier: str

async def refresh_access_token(refresh_token: str) -> dict:
    """Обновление пары токенов через refresh_token."""
    token_url = f"{settings.keycloak_url}/realms/{settings.realm}/protocol/openid-connect/token"
    data = {
        "grant_type": "refresh_token",
        "client_id": settings.client_id,
        "refresh_token": refresh_token,
    }
    async with httpx.AsyncClient() as client:
        resp = await client.post(token_url, data=data)
        if resp.status_code != 200:
            raise HTTPException(status_code=401, detail="Token refresh failed")
        return resp.json()

async def get_valid_access_token(session_id: str, response: Response) -> str:
    """
    Возвращает действующий access_token.
    Если он истёк, обновляет его через refresh_token и сохраняет в Redis.
    """
    session_data = await redis_client.hgetall(f"session:{session_id}")
    if not session_data:
        raise HTTPException(status_code=401, detail="Session not found")

    access_token = session_data.get("access_token")
    refresh_token = session_data.get("refresh_token")

    userinfo_url = f"{settings.keycloak_url}/realms/{settings.realm}/protocol/openid-connect/userinfo"
    headers = {"Authorization": f"Bearer {access_token}"}
    async with httpx.AsyncClient() as client:
        user_resp = await client.get(userinfo_url, headers=headers)
        if user_resp.status_code == 401:
            new_tokens = await refresh_access_token(refresh_token)
            access_token = new_tokens["access_token"]
            refresh_token = new_tokens["refresh_token"]
            await redis_client.hset(
                f"session:{session_id}",
                mapping={
                    "access_token": access_token,
                    "refresh_token": refresh_token,
                }
            )
    return access_token

async def rotate_session(session_id: str, response: Response) -> str:
    """
    Ротация идентификатора сессии для предотвращения session fixation.
    Создаёт новый session_id, переносит токены, удаляет старый ключ.
    Возвращает новый session_id.
    """
    data = await redis_client.hgetall(f"session:{session_id}")
    if not data:
        raise HTTPException(status_code=401, detail="Session not found")

    new_session_id = secrets.token_urlsafe(32)
    await redis_client.hset(f"session:{new_session_id}", mapping=data)
    await redis_client.expire(f"session:{new_session_id}", 30 * 24 * 3600)
    await redis_client.delete(f"session:{session_id}")

    response.set_cookie(
        key="session_id",
        value=new_session_id,
        httponly=True,
        secure=False,   # для localhost; в продакшене True
        samesite="lax",
        max_age=30 * 24 * 3600,
    )
    return new_session_id

@app.post("/api/auth/token")
async def exchange_code(request: TokenRequest, response: Response):
    """Обмен кода на токены (PKCE) и создание сессии."""
    token_url = f"{settings.keycloak_url}/realms/{settings.realm}/protocol/openid-connect/token"
    data = {
        "grant_type": "authorization_code",
        "client_id": settings.client_id,
        "code": request.code,
        "redirect_uri": request.redirect_uri,
        "code_verifier": request.code_verifier,
    }
    async with httpx.AsyncClient() as client:
        resp = await client.post(token_url, data=data)
        if resp.status_code != 200:
            raise HTTPException(status_code=401, detail="Token exchange failed")
        tokens = resp.json()

    session_id = secrets.token_urlsafe(32)

    await redis_client.hset(
        f"session:{session_id}",
        mapping={
            "access_token": tokens["access_token"],
            "refresh_token": tokens["refresh_token"],
        }
    )
    await redis_client.expire(f"session:{session_id}", 30 * 24 * 3600)

    response.set_cookie(
        key="session_id",
        value=session_id,
        httponly=True,
        secure=False,   # для localhost; в продакшене True
        samesite="lax",
        max_age=30 * 24 * 3600,
    )
    return {"status": "authenticated"}

@app.get("/api/protected")
async def protected_resource(response: Response, session_id: str = Cookie(None)):
    """Пример защищённого ресурса с ротацией сессии."""
    if not session_id:
        raise HTTPException(status_code=401, detail="No session")

    access_token = await get_valid_access_token(session_id, response)

    await rotate_session(session_id, response)

    return {"message": "Access granted", "token_preview": access_token[:15] + "..."}

@app.post("/api/auth/logout")
async def logout(response: Response, session_id: str = Cookie(None)):
    """Удаление сессии."""
    if session_id:
        await redis_client.delete(f"session:{session_id}")
    response.delete_cookie("session_id")
    return {"status": "logged out"}

# Прокси для получения отчёта
@app.get("/api/reports")
async def get_report(response: Response, session_id: str = Cookie(None)):
    if not session_id:
        raise HTTPException(status_code=401, detail="No session")

    access_token = await get_valid_access_token(session_id, response)

    # Получаем user_id из Keycloak
    userinfo_url = f"{settings.keycloak_url}/realms/{settings.realm}/protocol/openid-connect/userinfo"
    headers = {"Authorization": f"Bearer {access_token}"}
    async with httpx.AsyncClient() as client:
        user_resp = await client.get(userinfo_url, headers=headers)
        if user_resp.status_code != 200:
            raise HTTPException(status_code=401, detail="Cannot fetch user info")
        user_data = user_resp.json()
        user_id = user_data.get("preferred_username") or user_data.get("sub")
        if not user_id:
            raise HTTPException(status_code=401, detail="User ID not found")

    # Проксируем запрос с добавлением заголовка X-User-ID
    async with httpx.AsyncClient() as client:
        report_resp = await client.get(
            f"{settings.reports_api_url}/reports",
            headers={"X-User-ID": user_id}
        )
        if report_resp.status_code != 200:
            raise HTTPException(status_code=report_resp.status_code, detail="Report service error")

        await rotate_session(session_id, response)
        return report_resp.json()