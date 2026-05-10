import os
import asyncio
import json
import time

import redis.asyncio as aioredis

REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")
STREAM_NAME = os.getenv("ANALYTICS_STREAM", "analytics:events")
CONSUMER_GROUP = "analytics-workers"
CONSUMER_NAME = os.getenv("CONSUMER_NAME", "worker-0")
DLQ_STREAM = "analytics:dlq"
MAX_RETRIES = 3
BATCH_SIZE = 50


async def process(event_type: str, fields: dict, redis: aioredis.Redis):
    if event_type == "url.click":
        code = fields.get("code", "")
        await redis.incr(f"clicks:{code}")
    elif event_type == "url.created":
        pass


async def main():
    redis = aioredis.from_url(REDIS_URL, decode_responses=True)

    try:
        await redis.xgroup_create(STREAM_NAME, CONSUMER_GROUP, id="0", mkstream=True)
    except Exception:
        pass

    while True:
        try:
            response = await redis.xreadgroup(
                CONSUMER_GROUP, CONSUMER_NAME,
                {STREAM_NAME: ">"},
                count=BATCH_SIZE, block=2000
            )
            if not response:
                continue

            _, messages = response[0]
            for msg_id, fields in messages:
                retry = int(fields.get("_retry", 0))
                try:
                    await process(fields.get("type", ""), fields, redis)
                    await redis.xack(STREAM_NAME, CONSUMER_GROUP, msg_id)
                except Exception:
                    if retry >= MAX_RETRIES:
                        await redis.xadd(DLQ_STREAM, {**fields, "failed_id": msg_id}, maxlen=5000)
                        await redis.xack(STREAM_NAME, CONSUMER_GROUP, msg_id)
                    else:
                        await redis.xadd(STREAM_NAME, {**fields, "_retry": str(retry + 1)}, maxlen=50000)
                        await redis.xack(STREAM_NAME, CONSUMER_GROUP, msg_id)

        except asyncio.CancelledError:
            break
        except Exception:
            await asyncio.sleep(1)

    await redis.aclose()


if __name__ == "__main__":
    asyncio.run(main())
