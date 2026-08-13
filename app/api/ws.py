"""WebSocket router for the live metric broadcast feed.

Clients connect to ``/ws/metrics`` and receive a continuous stream of JSON
messages with two shapes:

.. code-block:: json

   {"type": "health", "data": { ... SystemHealth ... }}
   {"type": "alert",  "data": { ... AnomalyAlert ... }}
"""

from __future__ import annotations

import logging

from fastapi import APIRouter, WebSocket, WebSocketDisconnect

from app.services.ws_manager import ws_manager

router = APIRouter(tags=["websocket"])
logger = logging.getLogger(__name__)


@router.websocket("/ws/metrics")
async def metrics_feed(websocket: WebSocket) -> None:
    """Subscribe to the live system-health and anomaly-alert feed."""
    await ws_manager.connect(websocket)
    try:
        # Keep the connection alive; the worker pushes updates out.
        while True:
            # Echo any inbound message back (simple keep-alive / control plane).
            message = await websocket.receive_text()
            if message.strip().lower() == "ping":
                await websocket.send_text("pong")
    except WebSocketDisconnect:
        ws_manager.disconnect(websocket)
    except Exception:
        ws_manager.disconnect(websocket)
        logger.exception("websocket feed terminated unexpectedly")
