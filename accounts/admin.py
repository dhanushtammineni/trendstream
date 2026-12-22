"""Trusted terminal-only bootstrap. Never accept passwords in argv."""
import argparse
import asyncio
import os
import sys
from getpass import getpass

import asyncpg
from argon2.exceptions import VerificationError
from dotenv import load_dotenv
from pydantic import ValidationError

from intelligence.scope import Principal
from .identity import Credentials
from .security import HASHER, audit, create_user


async def assign(c, uid, space, project):
    async with c.transaction():
        await c.execute("SELECT pg_advisory_xact_lock(2140083002)")
        if not await c.fetchval("""SELECT true FROM ts_members m JOIN ts_users u ON u.id=m.uid
            JOIN ts_workspaces w ON w.id=m.space
            WHERE m.uid=$1 AND m.space=$2 AND m.role='owner' AND u.admin AND NOT w.legacy
            FOR SHARE""",uid,space):
            raise ValueError("Administrator must own the destination")
        if not await c.fetchval("""UPDATE bi_projects SET workspace_key=$1 WHERE id=$2
            AND workspace_key IN (SELECT id FROM ts_workspaces WHERE legacy) RETURNING id""",space,project):
            raise ValueError("Unassigned legacy project required")
        await audit(c,"legacy_assigned",Principal(uid,space,"owner"),project)


async def main():
    load_dotenv()
    parser = argparse.ArgumentParser()
    parser.add_argument("command",choices=["bootstrap","create-user","assign"])
    parser.add_argument("login")
    parser.add_argument("--project",type=int)
    parser.add_argument("--space")
    args = parser.parse_args()
    if not sys.stdin.isatty():
        raise SystemExit("Interactive terminal required")
    password = getpass()
    try:
        creds = Credentials(login=args.login,password=password)
    except ValidationError:
        raise SystemExit("Use a valid login and a password of 15–128 characters") from None
    c = await asyncpg.connect(os.environ["DATABASE_URL"])
    try:
        if args.command != "assign":
            if password != getpass("Repeat password: "):
                raise SystemExit("Passwords differ")
            space = await create_user(c,creds.login,HASHER.hash(password),admin=args.command=="bootstrap")
            if not space:
                raise SystemExit("Account unavailable")
            print("Owner workspace",space)
        else:
            row = await c.fetchrow("SELECT id,password_hash FROM ts_users WHERE login=$1 AND admin",creds.login)
            if not row or not args.space or not args.project or not HASHER.verify(row["password_hash"],password):
                raise SystemExit("Administrator and destination required")
            await assign(c,row["id"],args.space,args.project)
            print("Project assigned")
    except VerificationError:
        raise SystemExit("Administrator and destination required") from None
    finally:
        await c.close()


if __name__ == "__main__":
    asyncio.run(main())
