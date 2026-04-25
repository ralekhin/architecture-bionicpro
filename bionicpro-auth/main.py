import secrets
import httpx
from fastapi import FastAPI, Request, Response, HTTPException, Cookie
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
import redis.asyncio as redis
from config import settings
import base64, json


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
    token_url = f"{settings.keycloak_url}/realms/{settings.realm}/protocol/openid-connect/token"
    data = {
        "grant_type": "refresh_token",
        "client_id": settings.client_id,
        "refresh_token": refresh_token,
    }
    async with httpx.AsyncClient() as client:
        resp = await client.post(token_url, data=data)
        print(f"DEBUG refresh: status={resp.status_code}, body={resp.text}")
        if resp.status_code != 200:
            raise HTTPException(status_code=401, detail="Token refresh failed")
        return resp.json()

async def get_valid_access_token(session_id: str, response: Response) -> str:
    session_data = await redis_client.hgetall(f"session:{session_id}")
    if not session_data:
        print(f"DEBUG get_valid: session not found for {session_id}")
        raise HTTPException(status_code=401, detail="Session not found")

    access_token = session_data.get("access_token")
    refresh_token = session_data.get("refresh_token")
    print(f"DEBUG get_valid: access_token={access_token[:15]}..., refresh_token={'present' if refresh_token else 'missing'}")

    userinfo_url = f"{settings.keycloak_url}/realms/{settings.realm}/protocol/openid-connect/userinfo"
    headers = {"Authorization": f"Bearer {access_token}"}
    async with httpx.AsyncClient() as client:
        user_resp = await client.get(userinfo_url, headers=headers)
        print(f"DEBUG get_valid: userinfo status={user_resp.status_code}")
        try:
            token_parts = access_token.split('.')
            payload_b64 = token_parts[1] + '=' * (4 - len(token_parts[1]) % 4)
            payload = json.loads(base64.urlsafe_b64decode(payload_b64).decode('utf-8'))
            print(f"DEBUG get_valid: token iss = {payload.get('iss')}")
        except:
            print("DEBUG get_valid: cannot decode token")
        if user_resp.status_code == 401:
            print("DEBUG get_valid: token expired, refreshing...")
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
            print(f"DEBUG get_valid: refreshed access_token={access_token[:15]}...")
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
        secure=False,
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
    print(f"DEBUG reports: session_id={session_id}")
    if not session_id:
        print("DEBUG reports: no session cookie")
        raise HTTPException(status_code=401, detail="No session")

    try:
        access_token = await get_valid_access_token(session_id, response)
    except HTTPException as e:
        print(f"DEBUG reports: get_valid_access_token failed: {e.detail}")
        raise

    userinfo_url = f"{settings.keycloak_url}/realms/{settings.realm}/protocol/openid-connect/userinfo"
    headers = {"Authorization": f"Bearer {access_token}"}
    async with httpx.AsyncClient() as client:
        user_resp = await client.get(userinfo_url, headers=headers)
        print(f"DEBUG reports: userinfo status={user_resp.status_code}")
        if user_resp.status_code != 200:
            print(f"DEBUG reports: userinfo body={user_resp.text}")
            raise HTTPException(status_code=401, detail="Cannot fetch user info")
        user_data = user_resp.json()
        print(f"DEBUG reports: user_data keys={list(user_data.keys())}")

    user_id = user_data.get("preferred_username") or user_data.get("username") or user_data.get("sub")
    print(f"DEBUG reports: extracted user_id={user_id}")
    if not user_id:
        raise HTTPException(status_code=401, detail="User ID not found")

    async with httpx.AsyncClient() as client:
        report_resp = await client.get(
            f"{settings.reports_api_url}/reports",
            headers={"X-User-ID": user_id}
        )
        if report_resp.status_code != 200:
            print(f"DEBUG reports: reports-api returned {report_resp.status_code}")
            raise HTTPException(status_code=report_resp.status_code, detail="Report service error")

        await rotate_session(session_id, response)
        return report_resp.json()
