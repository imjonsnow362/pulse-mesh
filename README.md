# pulse-mesh

PulseStream: a real-time order-processing playground with chaos and load controls and live telemetry.

```
client -> producer-api -> Kafka `orders` (6 partitions) -> stream-consumer -> PostgreSQL
          rate limit,                                      payment + circuit breaker
          idempotency                                      retries, then `orders.dlq`
```

The dashboard frontend is not built yet.

## Run it

Standalone (one JVM, in-memory broker and stores, no other services):

```powershell
docker compose -f infra/docker-compose.yml --profile standalone up -d --build standalone-app
```

Full stack (Kafka, Redis, PostgreSQL, Prometheus, Grafana, Jaeger and both services):

```powershell
docker compose -f infra/docker-compose.yml --profile apps up -d --build
```

Both use port 8080, so run one at a time. Tests need Docker: `cd backend; ./mvnw verify`.

## API

| Request | Body (all fields optional unless noted) | Effect |
|---|---|---|
| `POST /api/orders` | `customerId`, `amount`, `currency` (required); header `Idempotency-Key` | 202, or 200 for a repeated key, or 429 over 25 orders per 10 s per client |
| `POST /api/scenarios/burst` | `count` (1-500, default 500) | Load, with 5% of orders sent twice |
| `POST /api/scenarios/poison` | `type` (`failing` or `malformed`), `count` (1-10) | Retries then dead-letters, or dead-letters at once |
| `POST /api/scenarios/latency` | `delayMs` (default 2000), `durationSeconds` (default 30, 0 stops it) | Slows the payment service until the breaker opens |
| `GET /api/dlq?limit=50` | | Newest dead letters |
| `GET /api/stream/telemetry` | | Server-sent events, one `telemetry` snapshot per second |
| `GET /actuator/prometheus` | | Metrics (also on stream-consumer, port 8081) |

The snapshot format is defined by `TelemetrySnapshot.java`, with a sample in
`backend/common/src/main/resources/contract/telemetry.sample.json`.

## Deploy the backend to Render

Create a Blueprint from this repository; `render.yaml` describes one free standalone service.
Its data lives in memory and is lost whenever the service restarts or sleeps.
