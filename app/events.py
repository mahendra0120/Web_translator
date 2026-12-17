"""In-process pub/sub for translation progress (pairs with DB persistence)."""

from __future__ import annotations

import asyncio
from collections import defaultdict
from typing import Any


class TranslationEventBus:
    def __init__(self) -> None:
        self._subscribers: dict[int, list[asyncio.Queue[dict[str, Any]]]] = defaultdict(list)

    def subscribe(self, request_id: int) -> asyncio.Queue[dict[str, Any]]:
        queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
        self._subscribers[request_id].append(queue)
        return queue

    def unsubscribe(self, request_id: int, queue: asyncio.Queue[dict[str, Any]]) -> None:
        subscribers = self._subscribers.get(request_id)
        if not subscribers:
            return
        if queue in subscribers:
            subscribers.remove(queue)
        if not subscribers:
            del self._subscribers[request_id]

    async def publish(self, request_id: int, event: dict[str, Any]) -> None:
        for queue in list(self._subscribers.get(request_id, [])):
            await queue.put(event)


translation_bus = TranslationEventBus()
