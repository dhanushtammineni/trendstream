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
        for name in ("001_semantic.sql", "002_intelligence.sql"):
            await conn.execute((ROOT / "sql" / "migrations" / name).read_text(encoding="utf-8"))
            print(f"Applied {name}")
    finally:
        await conn.close()


if __name__ == "__main__":
    asyncio.run(main())
