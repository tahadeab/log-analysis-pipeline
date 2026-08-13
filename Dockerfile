# ------------------------------------------------------------------
# Log Analysis Pipeline — API + background worker image
# ------------------------------------------------------------------
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

# Dependency layer (changes rarely → cached).
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Application layer.
COPY app ./app
COPY main.py .
COPY ruff.toml .

EXPOSE 8000

# Default command starts the FastAPI server; the worker runs inside the
# same process (see StreamWorker started by the lifespan handler).
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000", "--workers", "1", "--loop", "uvloop"]
