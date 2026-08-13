"""WebSocket connection manager for real-time metric broadcasting.

Maintains the set of connected dashboard clients and fans out system-health
snapshots and anomaly alerts to every subscriber. Messages that cannot be
delivered to a dead connection are pruned automatically.
"""

from __future__ import annotations

import json
import logging
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from fastapi import WebSocket

logger = logging.getLogger(__name__)


class WebSocketManager:
    """Thread-safe broadcaster for WebSocket clients.

    Usage::

        manager = WebSocketManager()
        # On connection:
        ws = await manager.connect(websocket)
        # Periodically (from the worker):
        await manager.broadcast_health(health_snapshot)
    """

    def __init__(self) -> None:
        self._clients: set[WebSocket] = set()

    async def connect(self, websocket: WebSocket) -> WebSocket:
        """Accept a new WebSocket connection and register it."""
        await websocket.accept()
        self._clients.add(websocket)
        logger.info("websocket client connected (total=%d)", len(self._clients))
        return websocket

    def disconnect(self, websocket: WebSocket) -> None:
        """Unregister a WebSocket connection."""
        self._clients.discard(websocket)
        logger.info("websocket client disconnected (total=%d)", len(self._clients))

    @property
    def client_count(self) -> int:
        return len(self._clients)

    async def broadcast(self, payload: dict[str, Any]) -> None:
        """Send ``payload`` (as JSON) to every connected client.

        Dead connections are silently removed from the registry.
        """
        if not self._clients:
            return
        message = json.dumps(payload, default=str)
        dead: set[WebSocket] = set()
        for client in self._clients:
            try:
                await client.send_text(message)
            except Exception:
                dead.add(client)
        for client in dead:
            self.disconnect(client)

    async def broadcast_health(self, health: dict[str, Any]) -> None:
        """Broadcast a :class:`SystemHealth` snapshot to all clients."""
        await self.broadcast({"type": "health", "data": health})

    async def broadcast_alert(self, alert: dict[str, Any]) -> None:
        """Broadcast an anomaly alert to all clients."""
        await self.broadcast({"type": "alert", "data": alert})


# Module-level singleton shared by the API and worker layers.
ws_manager = WebSocketManager()


__all__ = ["WebSocketManager", "ws_manager"]
