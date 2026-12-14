# Deploying PulseStream

The live demo runs the backend on Render and the dashboard on Vercel, against three free managed services.
Deploy the backend first: the dashboard needs its URL.

For a demo with no external accounts, skip to [Standalone demo](#standalone-demo).

## Before you start

Create three free services and keep these values to hand:

- **Neon** (PostgreSQL): create a project. Note the direct host, not the pooled one, plus the database, role and password.
- **Upstash** (Redis): create a database. Note the `rediss://` URL, not the REST URL or token.
- **Aiven** (Kafka): create a free Kafka service. Under **Advanced configuration**, enable
  `kafka_authentication_methods.sasl`. Note the SASL host and port, user, password and CA certificate.
  If SASL is not offered, use a client certificate instead (see [Kafka without SASL](#kafka-without-sasl)).

`.env.example` shows the format of each value.

## 1. Backend on Render

`render.yaml` describes one free web service. It runs the `cloud` profile in a single JVM.

1. In Render, choose **New > Blueprint** and select this repository.
2. Enter these values when Render asks. They are the only secrets in the Blueprint:
   - `SPRING_DATASOURCE_URL`, `SPRING_DATASOURCE_USERNAME`, `SPRING_DATASOURCE_PASSWORD` (Neon)
   - `REDIS_URL` (Upstash)
   - `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_SASL_USERNAME`, `KAFKA_SASL_PASSWORD`, `KAFKA_CA_CERT` (Aiven)
3. Wait for the deploy, then copy the service URL.
4. Check that `<service URL>/actuator/health/readiness` reports `UP`. Then check
   `<service URL>/actuator/health`, which also checks the database and Redis.

The app creates the `orders` and `orders.dlq` topics with 2 partitions each.

### Kafka without SASL

`render.yaml` sets `KAFKA_SECURITY_PROTOCOL=SASL_SSL`. If Aiven did not offer SASL, change it on the
Render service to `SSL`, and set `KAFKA_CLIENT_CERT` and `KAFKA_CLIENT_KEY` to the access certificate and key.
Leave the SASL variables empty.

## 2. Dashboard on Vercel

1. In Vercel, choose **Add New > Project** and import this repository.
2. Set **Root Directory** to `frontend`. The Next.js defaults are right for everything else.
3. Add the environment variable `NEXT_PUBLIC_API_URL` with the Render service URL, without a trailing slash.
4. Deploy. The value is compiled into the bundle, so redeploy after changing it.

The backend accepts browser requests from `http://localhost:3000` and `https://*.vercel.app`. For a custom
domain, set `PULSESTREAM_CORS_ALLOWEDORIGINS` on the Render service to a comma-separated list of origins.

## Free-tier limits

- **Render:** the service sleeps when idle and takes about a minute to wake. The dashboard shows
  **Simulated** until then.
- **Upstash:** allows 500,000 commands a month. An awake backend uses about 2 a second, and an open
  dashboard several more. Do not keep the service awake with an uptime pinger; it will use up the quota.
- **Aiven:** powers off an idle free service. Turn it on again in its console.

## Standalone demo

For a demo with no external services, set `SPRING_PROFILES_ACTIVE=standalone` on the Render service
(overriding the `cloud` value in `render.yaml`). It uses in-memory stores, so its data is lost on restart.
