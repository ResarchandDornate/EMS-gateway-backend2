"""
Create a site admin (org_admin) who signs in with a login id + password, scoped to one site.

org_admin sees every site in its organization (src/rbac/service.py get_user_sites); it carries
command:write/config:write (control) but NOT site:manage/org:manage, so the Site Config tab
stays hidden. To see ONLY the target site, that organization must contain ONLY that site --
this script verifies it and refuses otherwise, so it never exposes a second site. Effective
permission = role perm AND org-allowed perm, so it turns the control perms ON for the org
(command:write is OFF by default) and keeps the admin perms OFF.

Login id is stored as the user's phone (all digits) or email (otherwise); sign-in matches it
by src/auth/repository.get_by_identifier (email OR phone). Password comes from the environment
so no secret is committed.

Run from the repo root on the server (DATABASE_URL must point at the live DB):
    DRY-RUN:  python -m scripts.create_site_admin --site kalpa --login 9623933527
    COMMIT:   ADMIN_PASSWORD='...' python -m scripts.create_site_admin --site kalpa --login 9623933527 --commit
"""
import asyncio
import os
import sys

from sqlalchemy import func, or_, select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from src.config import get_settings
from src.auth.security import hash_password_async
from src.auth.models import UserModel
from src.rbac.models import OrganizationPermissionModel, RoleModel, UserRoleModel
from src.tenancy.organizations.models import OrganizationModel
from src.tenancy.sites.models import SiteModel
from src.tenancy.gateways.models import GatewayModel

CONTROL_PERMS = [
    "dashboard:view", "telemetry:read", "soc:read", "solis:read",
    "alarms:read", "alarms:ack", "anomaly:read", "history:read",
    "config:read", "config:write", "command:write", "data:export",
]
DENY_PERMS = ["site:manage", "org:manage", "user:manage"]   # no Site Config / admin


def _arg(name: str) -> str | None:
    if name in sys.argv:
        i = sys.argv.index(name)
        if i + 1 < len(sys.argv):
            return sys.argv[i + 1]
    return None


async def main() -> None:
    site_match = _arg("--site")
    login = _arg("--login")
    commit = "--commit" in sys.argv
    if not site_match or not login:
        print("usage: --site <name-fragment> --login <phone-or-username> [--commit]")
        return

    is_phone = login.isdigit()
    password = os.environ.get("ADMIN_PASSWORD")

    engine = create_async_engine(get_settings().database_url)
    async with async_sessionmaker(engine, expire_on_commit=False)() as s:
        m = site_match.lower()
        site = (await s.execute(select(SiteModel).where(
            func.lower(SiteModel.name).like(f"%{m}%")
            | func.lower(SiteModel.site_key).like(f"%{m}%")))).scalars().first()
        if site is None:
            print(f"ABORT: no site matching '{site_match}'. Check the site name/key.")
            return

        org = (await s.execute(select(OrganizationModel).where(
            OrganizationModel.id == site.organization_id))).scalar_one()
        org_sites = (await s.execute(select(SiteModel).where(
            SiteModel.organization_id == org.id))).scalars().all()
        gateways = (await s.execute(select(GatewayModel).where(
            GatewayModel.site_id == site.id))).scalars().all()

        print(f"Target site : {site.name}  (site_key={site.site_key}, id={site.id})")
        print(f"Organization: {org.name}  (org_key={org.org_key}, id={org.id})")
        print(f"Sites in org: {[(x.name, x.site_key) for x in org_sites]}")
        print(f"Gateways     : {[g.gateway_key for g in gateways]}")
        print(f"Login id     : {login}  (stored as {'phone' if is_phone else 'email'})")

        if len(org_sites) != 1:
            print(f"ABORT: org '{org.name}' has {len(org_sites)} sites; an org_admin would see all of them.")
            print("       Create a dedicated single-site org for this site first, then re-run.")
            return
        if (await s.execute(select(UserModel).where(
                or_(UserModel.email == login, UserModel.phone == login)))).scalar_one_or_none():
            print(f"ABORT: login id '{login}' is already registered.")
            return

        role = (await s.execute(select(RoleModel).where(RoleModel.name == "org_admin"))).scalar_one()
        existing = {p.permission: p for p in (await s.execute(select(OrganizationPermissionModel).where(
            OrganizationPermissionModel.organization_id == org.id))).scalars()}
        print(f"Org perms to ALLOW: {[p for p in CONTROL_PERMS if not (existing.get(p) and existing[p].allowed)]}")
        print(f"Org perms to DENY : {[p for p in DENY_PERMS if existing.get(p) and existing[p].allowed]}")

        if not commit:
            print("\nDRY RUN -- nothing written. Re-run with --commit to apply.")
            return
        if not password:
            print("ABORT: set the password at run time, e.g. ADMIN_PASSWORD='...' before --commit.")
            return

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

        for p in CONTROL_PERMS:
            if existing.get(p):
                existing[p].allowed = True
            else:
                s.add(OrganizationPermissionModel(organization_id=org.id, permission=p, allowed=True))
        for p in DENY_PERMS:
            if existing.get(p):
                existing[p].allowed = False

        await s.commit()
        print(f"\nCreated org_admin id={user.id}  login={login}  org={org.name}")
        print("Login: that id + password on the dashboard sign-in.")
    await engine.dispose()


if __name__ == "__main__":
    asyncio.run(main())
