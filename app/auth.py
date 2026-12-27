from datetime import datetime, timedelta, timezone
from fastapi import Depends, HTTPException, Request
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
import jwt
from app.config import settings

bearer = HTTPBearer(auto_error=False)

def api_error(status_code: int, code: str, message: str, details: dict | None = None):
    raise HTTPException(
        status_code=status_code,
        detail={"error": {"code": code, "message": message, "details": details or {}}},
    )

def create_token(actor_id: str, role: str) -> str:
    payload = {
        "sub": actor_id,
        "role": role,
        "exp": datetime.now(timezone.utc) + timedelta(hours=24),
    }
    return jwt.encode(payload, settings.JWT_SECRET, algorithm="HS256")

async def get_actor(
    request: Request,
    creds: HTTPAuthorizationCredentials | None = Depends(bearer),
) -> dict:
    if not creds:
        api_error(401, "UNAUTHORIZED", "Missing Bearer token")
    try:
        data = jwt.decode(creds.credentials, settings.JWT_SECRET, algorithms=["HS256"])
        return {"id": data["sub"], "role": data["role"]}
    except jwt.PyJWTError:
        api_error(401, "INVALID_TOKEN", "Invalid or expired JWT")

def require_roles(*roles: str):
    async def _guard(actor: dict = Depends(get_actor)) -> dict:
        if actor["role"] not in roles:
            api_error(403, "FORBIDDEN", f"Role '{actor['role']}' not permitted")
        return actor
    return _guard
