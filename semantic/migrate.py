import asyncio
import os

import asyncpg
from dotenv import load_dotenv

from .config import ROOT


async def main():
    load_dotenv()
    conn = await asyncpg.connect(os.environ["DATABASE_URL"], timeout=5)
    try:
        migration = ROOT / "sql" / "migrations" / "001_semantic.sql"
        await conn.execute(migration.read_text(encoding="utf-8"))
        print("Semantic migration applied")
    finally:
        await conn.close()


if __name__ == "__main__":
    asyncio.run(main())
