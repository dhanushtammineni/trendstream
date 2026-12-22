"""Apply additive TrendStream migrations to new and existing installations."""
import asyncio
import os

import asyncpg
from dotenv import load_dotenv

from semantic.config import ROOT


async def main():
    load_dotenv()
    conn = await asyncpg.connect(os.environ["DATABASE_URL"], timeout=5)
    try:
        for name in (
            "sql/migrations/001_semantic.sql",
            "sql/migrations/002_intelligence.sql",
            "intelligence/003_signals.sql",
        ):
            await conn.execute((ROOT / name).read_text(encoding="utf-8"))
            print(f"Applied {name}")
        async with conn.transaction():
            for name in ("sql/init.sql", "sql/migrations/004_history.sql"):
                await conn.execute((ROOT / name).read_text(encoding="utf-8"))
        name = "sql/migrations/005_workspaces.sql"
        await conn.execute((ROOT / name).read_text(encoding="utf-8"))
        print(f"Applied {name}")
    finally:
        await conn.close()


if __name__ == "__main__":
    asyncio.run(main())
