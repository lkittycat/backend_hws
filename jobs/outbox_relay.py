import asyncio
import logging
import os

import asyncpg
from aiokafka import AIOKafkaProducer

from database import DEFAULT_DATABASE_URL

logger = logging.getLogger(__name__)


async def publish_batch(pool, producer):
    async with pool.acquire() as connection:
        async with connection.transaction():
            rows = await connection.fetch('''SELECT event_id, topic, key, payload FROM outbox
                WHERE published_at IS NULL ORDER BY created_at, event_id
                LIMIT 100 FOR UPDATE SKIP LOCKED''')
            for row in rows:
                await producer.send_and_wait(row['topic'], key=row['key'].encode(), value=row['payload'].encode())
                await connection.execute('UPDATE outbox SET published_at = now() WHERE event_id = $1', row['event_id'])
            return len(rows)


async def main():
    while True:
        pool = producer = None
        try:
            pool = await asyncpg.create_pool(os.getenv('DATABASE_URL', DEFAULT_DATABASE_URL))
            producer = AIOKafkaProducer(bootstrap_servers=os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092'))
            await producer.start()
            while True:
                if not await publish_batch(pool, producer):
                    await asyncio.sleep(1)
        except Exception:
            logger.exception('Relay failed; retrying')
            await asyncio.sleep(5)
        finally:
            if producer:
                await producer.stop()
            if pool:
                await pool.close()


if __name__ == '__main__':
    logging.basicConfig(level=logging.INFO)
    asyncio.run(main())
