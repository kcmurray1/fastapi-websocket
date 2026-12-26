from collections import defaultdict
from fastapi import WebSocket

from dataclasses import dataclass, field
import asyncio
from typing import Any
from uuid import uuid4


@dataclass
class SocketSession:
    connection_id: str
    ws: WebSocket
    queue: asyncio.Queue[dict[str, Any]] = field(default_factory=lambda: asyncio.Queue(maxsize=256))
    writer_task: asyncio.Task[None] | None = None

class ConnectionManager:
    def __init__(self) -> None:
        # multiple connections unified by a subscriber_id
        # EX) two tabs sharing a subscriber_id but different WS will receive the same
        # messages sent to the subscriber_id
        self._sessions: dict[str, dict[str, SocketSession]] = defaultdict(dict)
        self._lock = asyncio.Lock()
          

    async def connect(self, subscriber_id: str, ws: WebSocket) -> SocketSession:
        """create new WebSocket session for each unique subscriber_id"""
        await ws.accept()
        session = SocketSession(connection_id=uuid4().hex[:12], ws=ws)
        session.writer_task = asyncio.create_task(self._writer_loop(subscriber_id, session))

        async with self._lock:

            self._sessions[subscriber_id][session.connection_id] = session
        return session

    async def disconnect(self, subscriber_id: str, connection_id: str) -> None:
        """
        Remove WebSocket connection by subscriber_id. Removes subscriber if
        last WebSocket connection with specified subscriber_id
        """
        async with self._lock:
            bucket = self._sessions.get(subscriber_id)
            session = bucket.pop(connection_id, None) if bucket else None
            if bucket is not None and not bucket:
                self._sessions.pop(subscriber_id, None)

        if session is None:
            return

        if session.writer_task and not session.writer_task.done():
            session.writer_task.cancel()
            try:
                await session.writer_task
            except asyncio.CancelledError:
                pass

        try:
            await session.ws.close()
        except Exception:
            pass

    async def send_to(self, subscriber_id: str, payload: dict[str, Any]) -> int:
        """Enqueue a payload to all active sessions for subscriber_id. Returns delivered count."""
        async with self._lock:
            sessions = list(self._sessions.get(subscriber_id, {}).values())

        delivered = 0
        for session in sessions:
            try:
                # Drop oldest delta if full, or swap for put_nowait/disconnect on strict backpressure
                if session.queue.full():
                    _ = session.queue.get_nowait()
                session.queue.put_nowait(payload)
                delivered += 1
            except asyncio.QueueFull:
                pass
        return delivered
    
    async def close_all(self) -> None:
        async with self._lock:
            pairs = [
                (sub_id, conn_id)
                for sub_id, bucket in self._sessions.items()
                for conn_id in bucket
            ]
        for sub_id, conn_id in pairs:
            await self.disconnect(sub_id, conn_id)
            
    
    async def _writer_loop(self, subscriber_id: str, session: SocketSession) -> None:
        try:
            while True:
                payload = await session.queue.get()
                await session.ws.send_json(payload)
                session.queue.task_done()
        except asyncio.CancelledError:
            raise
        except Exception:
            # Evict dead/stalled socket without blocking other sessions
            asyncio.create_task(self.disconnect(subscriber_id, session.connection_id))
            
manager = ConnectionManager()