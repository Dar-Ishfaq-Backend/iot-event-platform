"""
api/websocket/manager.py
-------------------------
Manages all active WebSocket connections and routes real-time
messages from Redis pub/sub to the correct connected clients.

Architecture:
  Producer → Kafka → Consumer → Redis Pub/Sub → THIS MANAGER → WebSocket → Browser

The manager runs a background task that subscribes to Redis channels
and fans out messages to WebSocket clients. This decouples the
message source (Kafka consumers) from the delivery layer (WS clients).

Scalability note:
  Because we use Redis pub/sub as the message bus, multiple API
  instances can share the same Redis and all clients (across instances)
  receive messages. This is the standard horizontal scaling pattern.
"""

import asyncio
import json
from collections import defaultdict
from typing import Dict, Set

from fastapi import WebSocket
import redis.asyncio as aioredis

from shared.config.settings import settings
from shared.utils.logging import get_logger

logger = get_logger(__name__)


class ConnectionManager:
    """
    Thread-safe (asyncio-safe) registry of active WebSocket connections.

    Subscriptions:
      - "alerts"  → all connections interested in alerts
      - "device:<device_id>" → connections watching a specific device
      - "all"     → connections that want every event (dashboard overview)
    """

    def __init__(self):
        # channel_name → set of WebSocket connections
        self._subscriptions: Dict[str, Set[WebSocket]] = defaultdict(set)
        self._lock = asyncio.Lock()
        self._redis_listener_task: asyncio.Task | None = None

    async def connect(self, websocket: WebSocket, channels: list[str]) -> None:
        """Accept and register a new WebSocket connection."""
        await websocket.accept()
        async with self._lock:
            for channel in channels:
                self._subscriptions[channel].add(websocket)
        total = sum(len(s) for s in self._subscriptions.values())
        logger.info("ws_client_connected",
                    channels=channels, total_connections=total)

    async def disconnect(self, websocket: WebSocket) -> None:
        """Remove a disconnected WebSocket from all subscriptions."""
        async with self._lock:
            for channel_set in self._subscriptions.values():
                channel_set.discard(websocket)
        logger.info("ws_client_disconnected")

    async def broadcast_to_channel(self, channel: str, message: dict) -> None:
        """
        Send a message to all WebSocket clients subscribed to `channel`.
        Dead connections are removed silently.
        """
        payload = json.dumps(message)
        dead_connections: Set[WebSocket] = set()

        async with self._lock:
            subscribers = set(self._subscriptions.get(channel, set()))

        for ws in subscribers:
            try:
                await ws.send_text(payload)
            except Exception:
                dead_connections.add(ws)

        # Clean up dead connections
        if dead_connections:
            async with self._lock:
                for ws in dead_connections:
                    for channel_set in self._subscriptions.values():
                        channel_set.discard(ws)

    async def start_redis_listener(self) -> None:
        """
        Background task: subscribes to Redis pub/sub and routes
        messages to the appropriate WebSocket channel.
        """
        redis = aioredis.from_url(settings.redis_url, decode_responses=True)
        pubsub = redis.pubsub()

        # Subscribe to alert channel and wildcard device channels
        await pubsub.psubscribe("iot:alerts", "iot:device:*")
        logger.info("redis_pubsub_subscribed")

        try:
            async for message in pubsub.listen():
                if message["type"] not in ("message", "pmessage"):
                    continue

                try:
                    data = json.loads(message["data"])
                    channel = message["channel"]

                    if channel == "iot:alerts":
                        # Fan out to all "alerts" subscribers
                        await self.broadcast_to_channel("alerts", {
                            "type": "alert",
                            "payload": data,
                        })
                        # Also send to "all" subscribers
                        await self.broadcast_to_channel("all", {
                            "type": "alert",
                            "payload": data,
                        })

                    elif channel.startswith("iot:device:"):
                        device_id = channel.split("iot:device:")[1]
                        # Send to device-specific subscribers
                        await self.broadcast_to_channel(
                            f"device:{device_id}",
                            {"type": "event", "payload": data},
                        )
                        # Also send to "all" subscribers
                        await self.broadcast_to_channel("all", {
                            "type": "event",
                            "payload": data,
                        })

                except (json.JSONDecodeError, KeyError) as exc:
                    logger.warning("ws_message_parse_error", error=str(exc))

        except asyncio.CancelledError:
            logger.info("redis_listener_stopped")
        finally:
            await pubsub.unsubscribe()
            await redis.close()

    def start_background_listener(self) -> None:
        """Call this once during API startup."""
        self._redis_listener_task = asyncio.create_task(
            self.start_redis_listener(),
            name="redis-ws-listener",
        )

    async def stop(self) -> None:
        if self._redis_listener_task:
            self._redis_listener_task.cancel()


# Singleton — shared across all FastAPI routes
ws_manager = ConnectionManager()
