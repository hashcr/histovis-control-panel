# HistoVis Control Panel

Lightweight FastAPI + HTML dashboard for monitoring the HistoVis stack over the shared `histovis-network`.

## Features
- Live health and latency checks across PostgreSQL, RabbitMQ, MinIO/Silo, `user-service`, `images-service`, `analysis-service`, `consumer-qwen` (`model_ready`), `consumer-stardist` (`model_ready`), `consumer-tileserver`, and `histovis-app`.
- PostgreSQL schema and entity counts (`users`, `images`, `plugins`, `jobs`) plus live seeded image preview gallery.
- RabbitMQ queue consumer and message backlog status.
- One-click end-to-end API/storage smoke check and StarDist AI test job trigger.

## Quick Start

```bash
docker compose -f docker-compose.yaml up -d --build
```

Open `http://localhost:8099`. Override credentials or URLs via a `.env` file matching your `histovis-monorepo` / `histovis-workers` deployment.
