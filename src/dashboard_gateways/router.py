"""Dashboard gateway list.

Returns the gateways the signed-in user may see, for the dashboard picker:
  super_admin                    -> all gateways
  org_admin (no gateway grant)   -> every gateway in their organization's sites
  user with user_gateway_access  -> only their granted gateways

This replaces the admin `GET /sites/{site_id}/gateways` the proxy used to call, which required
site:manage (super_admin only) and so could not serve org_admin dashboards. Gated by dashboard:view,
which every dashboard role holds.
"""
from fastapi import APIRouter, Depends
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from src.database import get_session
from src.rbac.dependencies import require_permission
from src.rbac.service import get_user_gateways, get_user_sites
from src.tenancy.gateways.models import GatewayModel

router = APIRouter(prefix="/api/v1", tags=["dashboard-gateways"])


@router.get("/gateways")
async def list_user_gateways(
    user=Depends(require_permission("dashboard:view")),
    session: AsyncSession = Depends(get_session),
):
    sites = await get_user_sites(session, user)         # None -> all sites (super_admin)
    allowed = await get_user_gateways(session, user)    # None -> no gateway restriction
    stmt = select(GatewayModel)
    if sites is not None:
        stmt = stmt.where(GatewayModel.site_id.in_(sites))
    if allowed is not None:
        stmt = stmt.where(GatewayModel.id.in_(allowed))
    rows = (await session.execute(stmt)).scalars().all()
    return [
        {
            "id": str(g.id),
            "gateway_key": g.gateway_key,
            "site_id": str(g.site_id),
            "client_id": g.client_id,
            "enabled": g.enabled,
        }
        for g in rows
    ]
