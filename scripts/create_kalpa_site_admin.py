"""
Create a Kalpa-only site admin (org_admin) who signs in with phone + password.

org_admin sees every site in its organization (src/rbac/service.py get_user_sites),
carries command:write/config:write (control) but NOT site:manage/org:manage, so the
Site Config tab stays hidden. To see ONLY Kalpa the org must contain ONLY the Kalpa
site -- this script verifies that and refuses otherwise, so it never exposes a second
site. Effective permission = role perm AND org-allowed perm, so it also turns the
control perms ON for the org (command:write is OFF by default) and keeps admin OFF.

Run from the repo root on the server (DATABASE_URL must point at the live DB):
    DRY-RUN (default, writes nothing):  python -m scripts.create_kalpa_site_admin
    COMMIT:                             python -m scripts.create_kalpa_site_admin --commit
"""
import asyncio
import os
import sys

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from src.config import get_settings
from src.auth.security import hash_password_async
from src.auth.models import UserModel
from src.rbac.models import OrganizationPermissionModel, RoleModel, UserRoleModel
from src.tenancy.organizations.models import OrganizationModel
from src.tenancy.sites.models import SiteModel
from src.tenancy.gateways.models import GatewayModel

PHONE = "9623933527"
PASSWORD = os.environ.get("KALPA_ADMIN_PASSWORD")   # passed at run time, never committed
EMAIL = None              # login is by phone
SITE_MATCH = "kalpa"      # matched against site name / site_key (case-insensitive)

CONTROL_PERMS = [
    "dashboard:view", "telemetry:read", "soc:read", "solis:read",
    "alarms:read", "alarms:ack", "anomaly:read", "history:read",
    "config:read", "config:write", "command:write", "data:export",
]
DENY_PERMS = ["site:manage", "org:manage", "user:manage"]   # no Site Config / admin


async def main(commit: bool) -> None:
    engine = create_async_engine(get_settings().database_url)
    async with async_sessionmaker(engine, expire_on_commit=False)() as s:
        site = (await s.execute(select(SiteModel).where(
            func.lower(SiteModel.name).like(f"%{SITE_MATCH}%")
            | func.lower(SiteModel.site_key).like(f"%{SITE_MATCH}%")))).scalars().first()
        if site is None:
            print(f"ABORT: no site matching '{SITE_MATCH}'. Check the site name/key.")
            return

        org = (await s.execute(select(OrganizationModel).where(
            OrganizationModel.id == site.organization_id))).scalar_one()
        org_sites = (await s.execute(select(SiteModel).where(
            SiteModel.organization_id == org.id))).scalars().all()
        gateways = (await s.execute(select(GatewayModel).where(
            GatewayModel.site_id == site.id))).scalars().all()

        print(f"Kalpa site  : {site.name}  (site_key={site.site_key}, id={site.id})")
        print(f"Organization: {org.name}  (org_key={org.org_key}, id={org.id})")
        print(f"Sites in org: {[(x.name, x.site_key) for x in org_sites]}")
        print(f"Gateways     : {[g.gateway_key for g in gateways]}")

        if len(org_sites) != 1:
            print(f"ABORT: org '{org.name}' has {len(org_sites)} sites; an org_admin would see all of them.")
            print("       Create a dedicated Kalpa org (only the Kalpa site) first, then re-run.")
            return
        if (await s.execute(select(UserModel).where(UserModel.phone == PHONE))).scalar_one_or_none():
            print(f"ABORT: phone {PHONE} is already registered.")
            return

        role = (await s.execute(select(RoleModel).where(RoleModel.name == "org_admin"))).scalar_one()
        existing = {p.permission: p for p in (await s.execute(select(OrganizationPermissionModel).where(
            OrganizationPermissionModel.organization_id == org.id))).scalars()}
        print(f"Org perms to ALLOW: {[p for p in CONTROL_PERMS if not (existing.get(p) and existing[p].allowed)]}")
        print(f"Org perms to DENY : {[p for p in DENY_PERMS if existing.get(p) and existing[p].allowed]}")

        if not commit:
            print("\nDRY RUN -- nothing written. Re-run with --commit to apply.")
            return

        if not PASSWORD:
            print("ABORT: set the password at run time, e.g. "
                  "KALPA_ADMIN_PASSWORD='...' before --commit.")
            return

        user = UserModel(
            phone=PHONE, email=EMAIL, is_active=True,
            password_hash=await hash_password_async(PASSWORD),
            organization_id=org.id,
        )
        s.add(user)
        await s.flush()
        s.add(UserRoleModel(user_id=user.id, role_id=role.id))

        for p in CONTROL_PERMS:
            if existing.get(p):
                existing[p].allowed = True
            else:
                s.add(OrganizationPermissionModel(organization_id=org.id, permission=p, allowed=True))
        for p in DENY_PERMS:
            if existing.get(p):
                existing[p].allowed = False

        await s.commit()
        print(f"\nCreated org_admin id={user.id}  phone={PHONE}  org={org.name}")
        print("Login: phone number + password on the dashboard sign-in.")
    await engine.dispose()


if __name__ == "__main__":
    asyncio.run(main("--commit" in sys.argv))
