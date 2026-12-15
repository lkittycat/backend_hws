import json
from uuid import uuid4

from fastapi import Request


class TaskRepository:
    def __init__(self, pool):
        self.pool = pool

    async def create(self, item_id):
        async with self.pool.acquire() as connection:
            async with connection.transaction():
                exists = await connection.fetchval('SELECT id FROM items WHERE id = $1 FOR KEY SHARE', item_id)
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
        return await self.pool.fetchrow(
            'SELECT id AS task_id, status, is_violation, error_message FROM moderation_results WHERE id = $1', task_id
        )


def get_task_repository(request: Request):
    return TaskRepository(request.app.state.pool)
