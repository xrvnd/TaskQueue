import asyncio
import hashlib
import logging

from taskqueue.core.config import get_settings
from taskqueue.core.db import connect, ensure_indexes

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
            # $set on weight, $setOnInsert on vtime: re-seeding never resets fairness state.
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
            await db.fair_state.update_one(
                {"_id": tenant_id},
                {"$set": {"weight": weight}, "$setOnInsert": {"vtime": 0.0}},
                upsert=True,
            )
        await db.fair_state.update_one({"_id": "global"}, {"$setOnInsert": {"V": 0.0}}, upsert=True)
        log.info("seeded %d tenants", len(demo))
    finally:
        await client.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    asyncio.run(main())
