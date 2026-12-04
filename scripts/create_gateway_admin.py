"""
Create a gateway-scoped admin: an org_admin granted access to exactly ONE gateway, so they see
and control only that gateway even when several gateways share one site/org.

Scoping (src/rbac/service.py):
  - org_admin role -> control perms (command:write/config:write) but NOT site:manage/org:manage
    (no Site Config tab). Effective perm = role perm AND org-allowed perm, so the gateway's org
    must allow the control perms -> this script turns them on for that org.
  - user_gateway_access grant -> get_user_gateways -> require_gateway_read limits every gateway
    data/command endpoint to this gateway (403 for any other).
  - the dashboard /gateways picker (src/dashboard_gateways) then lists only this gateway.

Login id -> stored as phone (all digits) or email (otherwise); sign-in matches it by
src/auth/repository.get_by_identifier. Password comes from ADMIN_PASSWORD at run time.

Run from the repo root on the server (DATABASE_URL -> live DB):
    DRY-RUN:  python -m scripts.create_gateway_admin --gateway ems-gw-1 --login 9623933527
    COMMIT:   ADMIN_PASSWORD='...' python -m scripts.create_gateway_admin --gateway ems-gw-1 --login 9623933527 --commit
"""
import asyncio
import os
import sys

from sqlalchemy import or_, select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from src.config import get_settings
from src.auth.security import hash_password_async
from src.auth.models import UserModel
from src.rbac.models import OrganizationPermissionModel, RoleModel, UserRoleModel, UserGatewayAccessModel
from src.tenancy.organizations.models import OrganizationModel
from src.tenancy.sites.models import SiteModel
from src.tenancy.gateways.models import GatewayModel

# org-level perms the org_admin needs for control; turned ON for the gateway's org if off
CONTROL_PERMS = ["command:write", "config:write", "data:export"]


def _arg(name: str):
    if name in sys.argv:
        i = sys.argv.index(name)
        if i + 1 < len(sys.argv):
            return sys.argv[i + 1]
    return None


async def main() -> None:
    gw_key = _arg("--gateway")
    login = _arg("--login")
    commit = "--commit" in sys.argv
    if not gw_key or not login:
        print("usage: --gateway <gateway_key> --login <phone-or-username> [--commit]")
        return
    is_phone = login.isdigit()
    password = os.environ.get("ADMIN_PASSWORD")

    engine = create_async_engine(get_settings().database_url)
    async with async_sessionmaker(engine, expire_on_commit=False)() as s:
        gw = (await s.execute(select(GatewayModel).where(GatewayModel.gateway_key == gw_key))).scalars().first()
        if gw is None:
            print(f"ABORT: no gateway with key '{gw_key}'.")
            return
        site = (await s.execute(select(SiteModel).where(SiteModel.id == gw.site_id))).scalar_one()
        org = (await s.execute(select(OrganizationModel).where(OrganizationModel.id == site.organization_id))).scalar_one()

        print(f"Gateway      : {gw.gateway_key}  (id={gw.id})")
        print(f"Site         : {site.name}  (id={site.id})")
        print(f"Organization : {org.name}  (org_key={org.org_key}, id={org.id})")
        print(f"Login id     : {login}  (stored as {'phone' if is_phone else 'email'})")

        if (await s.execute(select(UserModel).where(or_(UserModel.email == login, UserModel.phone == login)))).scalar_one_or_none():
            print(f"ABORT: login id '{login}' already registered.")
            return

        existing = {p.permission: p for p in (await s.execute(select(OrganizationPermissionModel).where(
            OrganizationPermissionModel.organization_id == org.id))).scalars()}
        print(f"Org '{org.name}' control perms to ALLOW: {[p for p in CONTROL_PERMS if not (existing.get(p) and existing[p].allowed)]}")

        if not commit:
            print("\nDRY RUN -- nothing written. Re-run with --commit to apply.")
            return
        if not password:
            print("ABORT: set the password at run time, e.g. ADMIN_PASSWORD='...' before --commit.")
            return

        role = (await s.execute(select(RoleModel).where(RoleModel.name == "org_admin"))).scalar_one()
        user = UserModel(
            phone=login if is_phone else None,
            email=None if is_phone else login,
            is_active=True,
            password_hash=await hash_password_async(password),
            organization_id=org.id,
        )
        s.add(user)
        await s.flush()
        s.add(UserRoleModel(user_id=user.id, role_id=role.id))
        s.add(UserGatewayAccessModel(user_id=user.id, gateway_id=gw.id))
        for p in CONTROL_PERMS:
            if existing.get(p):
                existing[p].allowed = True
            else:
                s.add(OrganizationPermissionModel(organization_id=org.id, permission=p, allowed=True))

        await s.commit()
        print(f"\nCreated org_admin id={user.id}  login={login}  gateway={gw.gateway_key}  org={org.name}")
        print("Login: that id + password. Access: this gateway only.")
    await engine.dispose()


if __name__ == "__main__":
    asyncio.run(main())
