# pulse-mesh

PulseStream: a real-time order-processing playground with chaos and load controls and live telemetry.

```mermaid
flowchart LR
    UI["Dashboard<br/>Next.js on Vercel"] -->|POST orders and scenarios| API["producer-api<br/>rate limit, idempotency"]
    API -.->|"SSE telemetry, 1/s"| UI
    API <--> R[("Redis<br/>dedup, rate windows, telemetry")]
    API --> K{{"Kafka orders<br/>6 partitions"}}
    K --> C["stream-consumer pods<br/>payment + circuit breaker"]
    C <--> R
    C --> PG[("PostgreSQL")]
    C -->|"retries exhausted or unreadable"| DLQ{{"orders.dlq"}}
    DLQ --> C
```

In `standalone` mode both services run in one JVM, with in-memory stand-ins for Kafka and Redis and H2
for PostgreSQL. The `cloud` profile is the same single JVM against managed Kafka, Redis and PostgreSQL.

## Live

| Part | Address |
|---|---|
| Dashboard (Vercel) | https://pulse-mesh-one.vercel.app/ |
| Backend (Render, `cloud` profile) | https://pulsestream-backend-mn3u.onrender.com |
| Backend health | https://pulsestream-backend-mn3u.onrender.com/actuator/health |

The backend runs on Render's free tier, so it sleeps when idle and takes about a minute to wake. The dashboard
shows **Simulated** until the backend answers, then **Live**. Its Kafka, Redis and PostgreSQL are Aiven, Upstash
and Neon, also free tiers. See [Deploy](#deploy) and [docs/deploy.md](docs/deploy.md).

## Run it

Standalone (one JVM, in-memory broker and stores, no other services):

```powershell
docker compose -f infra/docker-compose.yml --profile standalone up -d --build standalone-app
```

Full stack (Kafka, Redis, PostgreSQL, Prometheus, Grafana, Jaeger and both services):

```powershell
docker compose -f infra/docker-compose.yml --profile apps up -d --build
```

Managed services (one JVM against your own Aiven, Upstash and Neon, with 512 MB as on Render): put the
values from the cloud block of `.env.example` in `.env`, then:

```powershell
docker compose -f infra/docker-compose.yml --profile cloud up -d --build standalone-cloud
```

All three use port 8080, so run one at a time. Tests need Docker: `cd backend; ./mvnw verify`.

## Run the dashboard

Needs Node 22.22+, 24.15+ or 26.

```powershell
cd frontend
```

```powershell
npm ci
```

```powershell
npm run dev
```

Open http://localhost:3000. The dashboard streams from `NEXT_PUBLIC_API_URL` (default
`http://localhost:8080`; see `frontend/.env.example`). While no backend answers, it runs a simulation in
the browser and says so with a **Simulated** badge, then switches to **Live** by itself when the backend
returns. Checks: `npm run lint`, `npm run test`, `npm run build`.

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

## Deploy

The backend runs on Render and the dashboard on Vercel, against free Neon, Upstash and Aiven services.
Step-by-step instructions are in [docs/deploy.md](docs/deploy.md).
