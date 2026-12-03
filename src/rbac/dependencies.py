import uuid

from fastapi import Depends, HTTPException, Request
from sqlalchemy.ext.asyncio import AsyncSession

from src.auth.router import get_current_user
from src.database import get_session
from src.rbac.service import get_gateway_site, get_user_gateways, get_user_permissions, get_user_sites


def require_permission(permission):
    async def check(
        user=Depends(get_current_user),
        session: AsyncSession = Depends(get_session),
    ):
        permissions = await get_user_permissions(session, user)
        if permission not in permissions:
            raise HTTPException(status_code=403, detail="Permission denied")
        return user

    return check


async def require_site_access(
    gateway_id: uuid.UUID,
    user=Depends(get_current_user),
    session: AsyncSession = Depends(get_session),
):
    gateway = await get_gateway_site(session, gateway_id)
    if gateway is None:
        raise HTTPException(status_code=404, detail="Gateway not found")

    site_id = gateway[0]
    sites = await get_user_sites(session, user)

    if sites is not None and site_id not in sites:
        raise HTTPException(status_code=403, detail="Site access denied")

    return site_id


async def require_gateway_read(
    request: Request,
    user=Depends(get_current_user),
    session: AsyncSession = Depends(get_session),
):
    """Gateway-level isolation. Unrestricted callers -- super_admin, or any user with no explicit
    user_gateway_access grant -- pass unchanged, so existing accounts are unaffected. A granted
    user must target one of their own gateways via gateway_id (path or query); any other gateway,
    or a missing gateway_id, is 403. Layered on top of require_site_read, not a replacement."""
    allowed = await get_user_gateways(session, user)
    if allowed is None:
        return
    raw = request.path_params.get("gateway_id") or request.query_params.get("gateway_id")
    if raw is None:
        raise HTTPException(status_code=403, detail="Gateway access denied")
    try:
        gid = uuid.UUID(str(raw))
    except (ValueError, TypeError):
        raise HTTPException(status_code=400, detail="Invalid gateway_id")
    if gid not in allowed:
        raise HTTPException(status_code=403, detail="Gateway access denied")
