from __future__ import annotations
import hmac
from typing import Optional
from pydantic import BaseModel
from fastapi import APIRouter, HTTPException, Depends, Header

from auth.deps import get_auth_token, decode_spac2_token
from config import WORKER_SECRET_KEY
from database.postgres import execute_pg_query
from services.user_service import get_profile

router = APIRouter(prefix="/api/auth", tags=["auth"])


class SyncUserPayload(BaseModel):
    user_id: Optional[int] = None
    username: str
    name: Optional[str] = None
    bio: Optional[str] = ""
    email: str
    status: Optional[str] = "online"
    avatar: Optional[str] = None
    is_verified: Optional[bool] = False
    email_verified: Optional[bool] = False


@router.get("/me")
async def get_current_user(token: Optional[str] = Depends(get_auth_token)):
    """Verify Cloudflare-issued Spac2 JWT and return lightweight user profile for VPS apps."""
    if token:
        payload = decode_spac2_token(token)
        if payload:
            lookup = payload.get("email") or payload.get("username") or str(payload.get("user_id") or "")
            if lookup:
                p = await get_profile(lookup)
                if p:
                    return p
                # Fallback to JWT claims if user hasn't mirrored into Postgres yet
                uid = int(payload.get("user_id") or 0)
                uname = (payload.get("username") or "").strip().lower()
                return {
                    "id": uid,
                    "user_id": uid,
                    "username": uname,
                    "name": uname or "User",
                    "email": (payload.get("email") or "").strip().lower(),
                    "bio": "",
                    "status": "online",
                }

    raise HTTPException(status_code=401, detail="Unauthorized: No active session found.")


@router.post("/internal/sync-user", include_in_schema=False)
async def internal_sync_user(
    req: SyncUserPayload,
    x_spac2_secret: Optional[str] = Header(None, alias="X-Spac2-Secret"),
):
    """Receive lightweight user display mirror from Cloudflare Auth Worker (sever.spac2.com)."""
    if not WORKER_SECRET_KEY or not x_spac2_secret or not hmac.compare_digest(x_spac2_secret, WORKER_SECRET_KEY):
        raise HTTPException(status_code=403, detail="Forbidden")

    clean_email = req.email.strip().lower()
    clean_username = req.username.strip().lower()
    if not clean_email or not clean_username:
        raise HTTPException(status_code=400, detail="email and username are required")

    await execute_pg_query(
        """
        INSERT INTO users (user_id, username, name, bio, email, status, avatar, is_verified, email_verified, updated_at)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, CURRENT_TIMESTAMP)
        ON CONFLICT (email) DO UPDATE SET
            user_id = COALESCE(EXCLUDED.user_id, users.user_id),
            username = EXCLUDED.username,
            name = COALESCE(EXCLUDED.name, users.name),
            bio = COALESCE(EXCLUDED.bio, users.bio),
            status = COALESCE(EXCLUDED.status, users.status),
            avatar = COALESCE(EXCLUDED.avatar, users.avatar),
            is_verified = EXCLUDED.is_verified OR users.is_verified,
            email_verified = EXCLUDED.email_verified OR users.email_verified,
            updated_at = CURRENT_TIMESTAMP
        """,
        req.user_id,
        clean_username,
        req.name or clean_username,
        req.bio or "",
        clean_email,
        req.status or "online",
        req.avatar,
        bool(req.is_verified),
        bool(req.email_verified),
    )
    return {"status": "success"}
