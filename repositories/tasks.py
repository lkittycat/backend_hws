import json
from contextlib import AsyncExitStack
from uuid import uuid4

from fastapi import Request


class TaskRepository:
    def __init__(self, pool, cache=None):
        self.pool = pool
        self.cache = cache

    async def create(self, item_id):
        async with self.pool.acquire() as connection:
            async with connection.transaction():
                exists = await connection.fetchval('SELECT id FROM items WHERE id = $1 AND NOT is_closed FOR UPDATE', item_id)
                if exists is None:
                    return None
                row = await connection.fetchrow(
                    "INSERT INTO moderation_results (item_id, status) VALUES ($1, 'pending') RETURNING id, created_at", item_id
                )
                event_id = uuid4()
                payload = {'event_id': str(event_id), 'task_id': row['id'], 'item_id': item_id,
                           'created_at': row['created_at'].isoformat()}
                await connection.execute(
                    'INSERT INTO outbox (event_id, topic, key, payload) VALUES ($1, $2, $3, $4::jsonb)',
                    event_id, 'moderation.requests', str(item_id), json.dumps(payload),
                )
                return row['id']

    async def get(self, task_id):
        if self.cache is None:
            return await self._get_from_database(task_id)
        async with self.cache.lock(task_id):
            result = await self.cache.get(task_id)
            if result is not None:
                # Invalidation may have failed while Redis was down. Verify the
                # task still exists before serving a cached completed result.
                exists = await self.pool.fetchval('SELECT 1 FROM moderation_results WHERE id = $1', task_id)
                return result if exists else None
            row = await self._get_from_database(task_id)
            if row is not None:
                result = dict(row)
                # Pending and failed tasks can change; cache only final successes.
                if result['status'] == 'completed':
                    await self.cache.set(task_id, result)
                return result
            return None

    async def _get_from_database(self, task_id):
        return await self.pool.fetchrow(
            'SELECT id AS task_id, status, is_violation, error_message FROM moderation_results WHERE id = $1', task_id
        )

    async def close_item(self, item_id):
        async with AsyncExitStack() as locks:
            async with self.pool.acquire() as connection:
                async with connection.transaction():
                    item = await connection.fetchrow('SELECT id FROM items WHERE id = $1 FOR UPDATE', item_id)
                    if item is None:
                        return False
                    rows = await connection.fetch('SELECT id FROM moderation_results WHERE item_id = $1 ORDER BY id', item_id)
                    if self.cache:
                        for row in rows:
                            await locks.enter_async_context(self.cache.lock(row['id']))
                        for row in rows:
                            await self.cache.delete(row['id'])
                    await connection.execute('DELETE FROM moderation_results WHERE item_id = $1', item_id)
                    await connection.execute('UPDATE items SET is_closed = TRUE WHERE id = $1', item_id)
            # Keep the cache locks until the transaction has committed.
            return True


def get_task_repository(request: Request):
    return TaskRepository(request.app.state.pool, request.app.state.prediction_cache)
