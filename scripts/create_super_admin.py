"""
Create or correct a super_admin: a user with the super_admin role (unrestricted -- bypasses
org/site/gateway scoping, holds all permissions). Idempotent -- creates the user if absent,
otherwise resets the password and ensures the super_admin role is attached.

super_admin carries no organization (organization_id stays NULL); scoping is bypassed in
src/rbac/service.py. Login matches the id via src/auth/repository.get_by_identifier.
Password comes from ADMIN_PASSWORD at run time -- never hard-code it.

Run from the repo root on the server (DATABASE_URL -> live DB):
    DRY-RUN:  python -m scripts.create_super_admin --login aditya@ornatesolar.com
    COMMIT:   ADMIN_PASSWORD='...' python -m scripts.create_super_admin --login aditya@ornatesolar.com --commit
"""
import asyncio
import os
import sys

from sqlalchemy import or_, select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from src.config import get_settings
from src.auth.security import hash_password_async
from src.auth.models import UserModel
from src.rbac.models import RoleModel, UserRoleModel

ROLE = "super_admin"


def _arg(name: str):
    if name in sys.argv:
        i = sys.argv.index(name)
        if i + 1 < len(sys.argv):
            return sys.argv[i + 1]
    return None


async def main() -> None:
    login = _arg("--login")
    commit = "--commit" in sys.argv
    if not login:
        print("usage: --login <email-or-phone> [--commit]")
        return
    is_phone = login.isdigit()
    password = os.environ.get("ADMIN_PASSWORD")

    engine = create_async_engine(get_settings().database_url)
    async with async_sessionmaker(engine, expire_on_commit=False)() as s:
        role = (await s.execute(select(RoleModel).where(RoleModel.name == ROLE))).scalar_one_or_none()
        if role is None:
            print(f"ABORT: role '{ROLE}' not found -- run the seed first.")
            return

        user = (await s.execute(select(UserModel).where(
            or_(UserModel.email == login, UserModel.phone == login)))).scalar_one_or_none()
        print(f"Login id : {login}  (stored as {'phone' if is_phone else 'email'})")
        print(f"Action   : {'update existing' if user else 'create new'} user, ensure role '{ROLE}'")

        if not commit:
            print("\nDRY RUN -- nothing written. Re-run with --commit to apply.")
            return
        if not password:
            print("ABORT: set the password at run time, e.g. ADMIN_PASSWORD='...' before --commit.")
            return

        pw_hash = await hash_password_async(password)
        if user is None:
            user = UserModel(
                phone=login if is_phone else None,
                email=None if is_phone else login,
                is_active=True,
                password_hash=pw_hash,
                organization_id=None,
            )
            s.add(user)
            await s.flush()
        else:
            user.password_hash = pw_hash
            user.is_active = True

        linked = (await s.execute(select(UserRoleModel).where(
            UserRoleModel.user_id == user.id, UserRoleModel.role_id == role.id))).scalar_one_or_none()
        if linked is None:
            s.add(UserRoleModel(user_id=user.id, role_id=role.id))

        await s.commit()
        print(f"\nOK: super_admin id={user.id}  login={login}  (password set, role '{ROLE}' ensured)")
    await engine.dispose()


if __name__ == "__main__":
    asyncio.run(main())
