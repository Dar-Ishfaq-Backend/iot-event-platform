FROM python:3.12-slim AS base

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

RUN apt-get update \
    && apt-get install -y --no-install-recommends curl \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY api ./api
COPY consumer ./consumer
COPY producer ./producer
COPY shared ./shared
COPY dashboard ./dashboard

FROM base AS api
CMD ["uvicorn", "api.main:app", "--host", "0.0.0.0", "--port", "8000"]

FROM base AS producer
CMD ["python", "-m", "producer.device_simulator"]

FROM base AS consumer
CMD ["python", "-m", "consumer.workers.event_processor"]

