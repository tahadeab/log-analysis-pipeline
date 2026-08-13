"""Entry point for the Log Analysis Pipeline API server.

Run locally with:

.. code-block:: bash

    uvicorn main:app --host 0.0.0.0 --port 8000 --workers 1

Inside Docker the command is managed by ``docker-compose.yml``.
"""

from __future__ import annotations

import uvicorn

from app.core.config import get_settings

if __name__ == "__main__":
    settings = get_settings()
    uvicorn.run(
        "main:app",
        host=settings.host,
        port=settings.port,
        log_level=settings.log_level.lower(),
    )
