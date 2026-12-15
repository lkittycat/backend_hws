import asyncio
import json
import logging
import os
import random
from datetime import datetime, timezone
from uuid import UUID

import asyncpg
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer

from database import DEFAULT_DATABASE_URL
from repositories.items import ItemRepository
from repositories.moderation import ModerationRepository
from services.moderation import ModerationService

logger = logging.getLogger(__name__)
TOPIC = 'moderation.requests'
DLQ = 'moderation.requests.dlq'
BASE_DELAY = 1.0
MAX_DELAY = 30.0
JITTER = 0.5


class TemporaryModerationError(Exception):
    pass


class PermanentModerationError(Exception):
    pass


def backoff_delay(attempt: int) -> float:
    return min(BASE_DELAY * 2 ** attempt, MAX_DELAY) + random.uniform(0, JITTER)


def parse_event(value):
    try:
        event = json.loads(value)
        if not isinstance(event, dict):
            raise ValueError('Expected an object')
        event_id = UUID(event['event_id'])
        task_id, item_id = event['task_id'], event['item_id']
        if any(type(x) is not int or not 0 < x <= 2147483647 for x in (task_id, item_id)):
            raise ValueError('Invalid task_id or item_id')
        return event_id, task_id, item_id
    except (ValueError, TypeError, KeyError, UnicodeDecodeError) as exc:
        raise PermanentModerationError(f'Invalid message: {exc}') from exc


async def process_event(pool, value, service=None):
    event_id, task_id, item_id = parse_event(value)
    service = service or ModerationService(ModerationRepository())
    try:
        async with pool.acquire() as connection:
            async with connection.transaction():
                inserted = await connection.fetchval('''INSERT INTO processed_events (event_id) VALUES ($1)
                    ON CONFLICT DO NOTHING RETURNING event_id''', event_id)
                if inserted is None:
                    logger.info('Skipping duplicate event %s', event_id)
                    return
                task = await connection.fetchrow('SELECT item_id, status FROM moderation_results WHERE id = $1 FOR UPDATE', task_id)
                if task is None or task['item_id'] != item_id:
                    raise PermanentModerationError('Task not found or item does not match')
                if task['status'] != 'pending':
                    return
                item = await ItemRepository(connection).get_prediction_data(item_id)
                if item is None:
                    raise PermanentModerationError('Advertisement not found')
                result = await asyncio.to_thread(service.predict, item)
                await connection.execute("""UPDATE moderation_results SET status = 'completed', is_violation = $2,
                    error_message = NULL, processed_at = now() WHERE id = $1""", task_id, result)
    except (asyncpg.PostgresError, asyncpg.InterfaceError, OSError, asyncio.TimeoutError) as exc:
        raise TemporaryModerationError(str(exc)) from exc


async def handle_with_retry(pool, message, producer, service=None):
    attempts = 0
    while True:
        attempts += 1
        try:
            await process_event(pool, message.value, service)
            return
        except TemporaryModerationError as exc:
            if attempts < 3:
                await asyncio.sleep(backoff_delay(attempts - 1))
                continue
            error = exc
        except PermanentModerationError as exc:
            error = exc
        break

    # Do not commit the Kafka offset if either the database or DLQ is unavailable.
    try:
        _, task_id, item_id = parse_event(message.value)
    except PermanentModerationError:
        task_id = item_id = None
    try:
        original = json.loads(message.value)
    except (ValueError, UnicodeDecodeError):
        original = message.value.decode('utf-8', errors='replace')
    payload = {'original_message': original, 'error_type': type(error).__name__, 'error_message': str(error),
               'attempts': attempts, 'time': datetime.now(timezone.utc).isoformat(),
               'topic': message.topic, 'partition': message.partition, 'offset': message.offset}
    await producer.send_and_wait(DLQ, key=message.key, value=json.dumps(payload).encode())
    if task_id is not None:
        async with pool.acquire() as connection:
            await connection.execute("""UPDATE moderation_results SET status = 'failed', error_message = $3,
                processed_at = now() WHERE id = $1 AND item_id = $2 AND status = 'pending'""", task_id, item_id, str(error))


async def main():
    while True:
        pool = consumer = producer = None
        try:
            pool = await asyncpg.create_pool(os.getenv('DATABASE_URL', DEFAULT_DATABASE_URL))
            servers = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
            producer = AIOKafkaProducer(bootstrap_servers=servers)
            consumer = AIOKafkaConsumer(TOPIC, bootstrap_servers=servers, group_id='moderation-worker',
                                        enable_auto_commit=False, auto_offset_reset='earliest')
            await producer.start()
            await consumer.start()
            async for message in consumer:
                await handle_with_retry(pool, message, producer)
                await consumer.commit()
        except Exception:
            logger.exception('Worker failed; retrying')
            await asyncio.sleep(5)
        finally:
            if consumer:
                await consumer.stop()
            if producer:
                await producer.stop()
            if pool:
                await pool.close()


if __name__ == '__main__':
    logging.basicConfig(level=logging.INFO)
    asyncio.run(main())
