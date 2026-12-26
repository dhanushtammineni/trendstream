"""Keep temporary test credentials only in memory until audit is ready."""
import asyncio,asyncpg,secrets,time,sys
from m14.real import db,root,safe,resources
from pathlib import Path
from accounts.security import create_user,HASHER
from intelligence.scope import principal,Principal
from intelligence.store import create_project,save_watchlist
from intelligence.config import Watchlist
async def main():
    assert root.name.isalnum() and (root/'start').exists() and safe(resources())
    login='test'+secrets.token_hex(6)
    pw=secrets.token_urlsafe(24)
    c=await asyncpg.connect(**db())
    assert not await c.fetchval("select to_regclass('bi_projects')")
    for name in ['sql/migrations/002_intelligence.sql','intelligence/003_signals.sql','sql/migrations/005_workspaces.sql']:
        await c.execute(Path(name).read_text(encoding='utf8'))
    space=await create_user(c,login,HASHER.hash(pw))
    uid=await c.fetchval('select id from ts_users where login=$1',login)
    principal.set(Principal(uid,space,'owner'))
    proj=await create_project(c,'Pilot')
    watch=await save_watchlist(c,Watchlist(name='Technology',entities=[dict(key=w,name=w,rules=[dict(phrase=w)]) for w in 'ai code python data software'.split()]),project_id=proj)
    print(watch['effective_at'],flush=True)
    await c.close()
    return login,pw,proj,watch
account=asyncio.run(main())
for _ in range(1500):
    if (Path('m14/results')/root.name/'audit.json').exists() and safe(resources()) and resources()['ram']>1500000000:
        from m14.real_api import run
        asyncio.run(run(account))
        break
    time.sleep(4)
else:
    raise TimeoutError("Audit or memory headroom unavailable")
