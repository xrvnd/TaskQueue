import asyncio
import hashlib
import logging

from taskqueue.core.config import get_settings
from taskqueue.core.db import connect, ensure_indexes
from taskqueue.services.fairness import register_tenant

log = logging.getLogger("taskqueue.seed")


async def main() -> None:
    settings = get_settings()
    client, db = connect(settings)
    try:
        await ensure_indexes(db)
        demo = [
            ("acme", settings.seed_key_acme, 1),
            ("globex", settings.seed_key_globex, 1),
            ("initech", settings.seed_key_initech, 3),
        ]
        for tenant_id, key, weight in demo:
            # Re-seeding updates weight and key but never resets fairness state.
            await db.tenants.update_one(
                {"_id": tenant_id},
                {
                    "$set": {
                        "name": tenant_id,
                        "key_hash": hashlib.sha256(key.encode()).hexdigest(),
                        "weight": weight,
                    }
                },
                upsert=True,
            )
            await register_tenant(db, tenant_id, weight)
        log.info("seeded %d tenants", len(demo))
    finally:
        await client.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    asyncio.run(main())
