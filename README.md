# HappyHeadlines

A distributed news platform built with microservices in Rust.

## Services

| Service | Port | Description |
|---|---|---|
| nginx | 3030 | Load balancer across 3 API instances |
| article_service | 3031–3033 / 4000–4007 | Article storage with continent-based sharding |
| comment_service | 6060 | Comments with LRU cache and profanity filtering |
| profanity_service | 5050 | Word-list profanity checker |
| draft_service | 7070 | Draft management |
| publisher_service | 8080 | Publishes articles via RabbitMQ |
| subscriber_service | 9191 | Newsletter subscriber list |
| newsletter_service | 9090 | Background newsletter dispatcher |

## Stack

- **Rust** — Warp + Tokio for async HTTP, sqlx for Postgres
- **PostgreSQL** — 11 isolated instances (per-service + per-continent shards)
- **RabbitMQ** — Article publish queue
- **Prometheus + Grafana** — Cache hit ratio dashboards
- **Loki + Promtail** — Centralised log aggregation
- **Jaeger** — Distributed tracing across all services

## Running

```bash
docker compose up --build
```

| Dashboard | URL |
|---|---|
| Grafana | http://localhost:3000 |
| Jaeger | http://localhost:16686 |
| RabbitMQ | http://localhost:15672 |
